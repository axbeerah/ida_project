-- =====================================================================
-- PHASE 3 FACTS : micro-batch rebuild of the date partitions listed in audit.p3_pending_dates
-- (delete + insert per EventDate, so a rerun of the same batch gives the same rows), then a
-- full reload of the small shipment-line traceability fact.
--
-- Dynamic range validation: every IoT reading is tested against the storage limits of each
-- medicine physically exposed to it, taken from the Dim_Medicine version effective that day.
--   warehouse zone logger -> lots on hand that day in the zones the logger monitors
--   (a class has loggers -01/-02, a lot in zone n is covered by logger ((n-1) mod 2) + 1)
--   in-transit logger     -> the lines of the shipment it travels with
-- A reading stands for its sampling interval: zone loggers 180 min (spread over 3 hourly
-- rows), in-transit loggers 60 min divided by the readings in that hour.
-- =====================================================================
create or replace temp table p3_days as
select distinct PendingDate as d from audit.p3_pending_dates;

create or replace temp table p3_reading as
select r.*, r.EventTs::date as EventDate,
       case when r.AssetType = 'Shipment'
            then 60.0 / count(*) over (partition by r.DeviceID, date_trunc('hour', r.EventTs))
            else 180.0 end as ExposureMinutes
from staging.p3_iot_reading r
where r.EventTs::date in (select d from p3_days);

create or replace temp table p3_ship_header as
select ShipmentID, any_value(DestinationWarehouseID) as DestinationWarehouseID,
       any_value(VehicleID) as VehicleID, any_value(OriginPlantID) as OriginPlantID
from staging.p3_shipment_line group by 1;

create or replace temp table p3_exposure as
select r.SensorReadingID, z.MedicineID, sum(z.PacksOnHand) as Packs
from p3_reading r
join staging.p3_zone_stock z
  on r.AssetType = 'WarehouseZone'
 and z.SnapshotDate = r.EventDate
 and z.WarehouseID = r.WarehouseID
 and z.StorageClass = r.StorageClass
 and lpad(((coalesce(try_cast(split_part(z.StorageZoneID, '-', 3) as integer), 1) - 1) % 2 + 1)::varchar, 2, '0')
     = split_part(r.StorageZoneID, '-', 3)
group by 1, 2
union all
select r.SensorReadingID, s.MedicineID, sum(s.ShippedPacks)
from p3_reading r
join staging.p3_shipment_line s on r.AssetType = 'Shipment' and s.ShipmentID = r.ShipmentID
group by 1, 2;

create or replace temp table p3_validated as
select e.SensorReadingID, e.MedicineID, e.Packs,
       coalesce(m.MedicineKey, -1) as MedicineKey,
       coalesce(m.StorageMinTempC::double, r.DeviceMinTempC) as AllowedMinTempC,
       coalesce(m.StorageMaxTempC::double, r.DeviceMaxTempC) as AllowedMaxTempC,
       coalesce(m.MaxHumidityPct::double, r.DeviceMaxHumidityPct) as AllowedMaxHumidityPct,
       r.TemperatureC, r.RelativeHumidityPct
from p3_exposure e
join p3_reading r using (SensorReadingID)
left join dwh.dim_medicine m
  on m.MedicineID = e.MedicineID
 and r.EventDate between m.EffectiveFromDate and m.EffectiveToDate
qualify row_number() over (partition by e.SensorReadingID, e.MedicineID
                           order by m.EffectiveFromDate desc nulls last) = 1;

create or replace temp table p3_validated_flags as
select *,
       case when TemperatureC < AllowedMinTempC or TemperatureC > AllowedMaxTempC then 1 else 0 end as TempBreach,
       case when RelativeHumidityPct > AllowedMaxHumidityPct then 1 else 0 end as HumidityBreach,
       greatest(AllowedMinTempC - TemperatureC, TemperatureC - AllowedMaxTempC, 0) as TempDeviationC,
       greatest(RelativeHumidityPct - AllowedMaxHumidityPct, 0) as HumidityDeviationPct
from p3_validated;

-- per reading: the tightest limits of everything exposed (falls back to the logger's own band)
create or replace temp table p3_reading_eval as
select r.*,
       coalesce(v.MedicinesExposed, 0) as MedicinesExposed,
       coalesce(v.PacksExposed, 0) as PacksExposed,
       coalesce(v.MedicinesBreached, 0) as MedicinesBreached,
       coalesce(v.PacksAtRisk, 0) as PacksAtRisk,
       coalesce(v.AllowedMinTempC, r.DeviceMinTempC) as AllowedMinTempC,
       coalesce(v.AllowedMaxTempC, r.DeviceMaxTempC) as AllowedMaxTempC,
       coalesce(v.AllowedMaxHumidityPct, r.DeviceMaxHumidityPct) as AllowedMaxHumidityPct
from p3_reading r
left join (
    select SensorReadingID, count(*) as MedicinesExposed, sum(Packs) as PacksExposed,
           count(*) filter (where TempBreach = 1 or HumidityBreach = 1) as MedicinesBreached,
           coalesce(sum(Packs) filter (where TempBreach = 1 or HumidityBreach = 1), 0) as PacksAtRisk,
           max(AllowedMinTempC) as AllowedMinTempC, min(AllowedMaxTempC) as AllowedMaxTempC,
           min(AllowedMaxHumidityPct) as AllowedMaxHumidityPct
    from p3_validated_flags group by 1
) v using (SensorReadingID);

-- ---------- hourly thermal exposure partitions
delete from dwh.fact_p3_thermal_exposure_hourly where EventDate in (select d from p3_days);

insert into dwh.fact_p3_thermal_exposure_hourly
with hours as (
    select r.*, h.k,
           date_trunc('hour', r.EventTs) + to_hours(h.k) as EventHour,
           case when r.AssetType = 'Shipment' then r.ExposureMinutes else 60.0 end as Minutes,
           case when r.TemperatureC < r.AllowedMinTempC or r.TemperatureC > r.AllowedMaxTempC then 1 else 0 end as TempOut,
           case when r.RelativeHumidityPct > r.AllowedMaxHumidityPct then 1 else 0 end as HumOut,
           greatest(r.AllowedMinTempC - r.TemperatureC, r.TemperatureC - r.AllowedMaxTempC, 0) as TempDev
    from p3_reading_eval r
    cross join range(0, 3) h(k)
    where r.AssetType = 'WarehouseZone' or h.k = 0
)
select h.EventHour, h.EventHour::date, cast(strftime(h.EventHour, '%Y%m%d') as integer), hour(h.EventHour),
       coalesce(dv.DeviceKey, -1), coalesce(fa.FacilityKey, -1), coalesce(ve.VehicleKey, -1),
       h.DeviceID, any_value(h.AssetType), any_value(h.StorageClass), any_value(h.StorageZoneID), any_value(h.ShipmentID),
       count(*) filter (where h.k = 0),
       round(sum(h.Minutes))::integer,
       round(avg(h.TemperatureC), 2), min(h.TemperatureC), max(h.TemperatureC),
       round(avg(h.RelativeHumidityPct), 2), max(h.RelativeHumidityPct),
       max(h.AllowedMinTempC), min(h.AllowedMaxTempC), min(h.AllowedMaxHumidityPct),
       max(h.MedicinesExposed), max(h.PacksExposed), max(h.MedicinesBreached), max(h.PacksAtRisk),
       count(*) filter (where h.k = 0 and (h.TempOut = 1 or h.HumOut = 1)),
       round(coalesce(sum(h.Minutes) filter (where h.TempOut = 1), 0))::integer,
       round(coalesce(sum(h.Minutes) filter (where h.HumOut = 1), 0))::integer,
       round(sum(h.TempDev * h.Minutes), 2),
       round(max(h.TempDev), 2),
       count(*) filter (where h.k = 0 and h.DeviceAlertFlag = 'Yes'),
       count(*) filter (where h.k = 0 and h.ShockG >= 2.5),
       max(h.ShockG),
       count(*) filter (where h.k = 0 and h.LateArrivalFlag = 'Yes'),
       case when max(h.TempOut) = 1 and max(h.HumOut) = 1 then 'Temperature + humidity excursion'
            when max(h.TempOut) = 1 then 'Temperature excursion'
            when max(h.HumOut) = 1 then 'Humidity excursion'
            when count(*) filter (where h.k = 0 and h.DeviceAlertFlag = 'Yes') > 0 then 'Logger alert only'
            else 'In range' end
from hours h
left join dwh.dim_device dv on dv.DeviceID = h.DeviceID
left join p3_ship_header sh on sh.ShipmentID = h.ShipmentID
left join dwh.dim_facility fa on fa.FacilityID = coalesce(h.WarehouseID, sh.DestinationWarehouseID)
left join dwh.dim_vehicle ve on ve.VehicleID = sh.VehicleID
group by h.EventHour, h.DeviceID, dv.DeviceKey, fa.FacilityKey, ve.VehicleKey;

-- ---------- excursion event partitions (reading x medicine outside that medicine's limits)
delete from dwh.fact_p3_excursion_event where EventDate in (select d from p3_days);

insert into dwh.fact_p3_excursion_event
select v.SensorReadingID, r.EventTs, r.EventDate, cast(strftime(r.EventDate, '%Y%m%d') as integer), hour(r.EventTs),
       v.MedicineKey, v.MedicineID, coalesce(dv.DeviceKey, -1), coalesce(fa.FacilityKey, -1), coalesce(ve.VehicleKey, -1),
       r.AssetType, r.StorageClass, r.StorageZoneID, r.ShipmentID,
       v.TemperatureC, v.RelativeHumidityPct, v.AllowedMinTempC, v.AllowedMaxTempC, v.AllowedMaxHumidityPct,
       v.TempBreach, v.HumidityBreach, round(v.TempDeviationC, 2), round(v.HumidityDeviationPct, 2),
       round(r.ExposureMinutes)::integer, v.Packs,
       case when v.TempDeviationC >= 2 or v.HumidityDeviationPct >= 10 then 'Critical' else 'Minor' end,
       r.DeviceAlertFlag
from p3_validated_flags v
join p3_reading r using (SensorReadingID)
left join dwh.dim_device dv on dv.DeviceID = r.DeviceID
left join p3_ship_header sh on sh.ShipmentID = r.ShipmentID
left join dwh.dim_facility fa on fa.FacilityID = coalesce(r.WarehouseID, sh.DestinationWarehouseID)
left join dwh.dim_vehicle ve on ve.VehicleID = sh.VehicleID
where v.TempBreach = 1 or v.HumidityBreach = 1;

-- ---------- shipment-line traceability (SSCC -> MO -> batch -> lot, with its in-transit thermal record)
create or replace table dwh.fact_p3_shipment_trace as
with sensor as (
    select ShipmentID, count(*) as LoggerReadings, min(TemperatureC) as MinTransitTempC,
           max(TemperatureC) as MaxTransitTempC, max(RelativeHumidityPct) as MaxTransitHumidityPct,
           max(ShockG) as MaxShockG, count(*) filter (where ShockG >= 2.5) as ShockEvents
    from staging.p3_iot_reading where AssetType = 'Shipment' group by 1
),
exc as (
    select ShipmentID, MedicineID, count(*) as SensorExcursionReadings,
           sum(ExposureMinutes) as SensorExcursionMinutes, max(TempDeviationC) as MaxTempDeviationC,
           count(*) filter (where Severity = 'Critical') as CriticalReadings
    from dwh.fact_p3_excursion_event where AssetType = 'Shipment' group by 1, 2
),
ship_packs as (select ShipmentID, sum(ShippedPacks) as ShipmentPacks from staging.p3_shipment_line group by 1)
select s.ShipmentID, s.LineNo, s.SSCC18, s.ManufacturingOrderID, s.ProductionBatchID,
       l.WarehouseLotID, l.ReceivingZoneID, l.LotFirstSnapshotDate,
       coalesce(m.MedicineKey, -1) as MedicineKey, s.MedicineID,
       coalesce(ve.VehicleKey, -1) as VehicleKey,
       coalesce(fo.FacilityKey, -1) as OriginFacilityKey,
       coalesce(fd.FacilityKey, -1) as DestinationFacilityKey,
       coalesce(cast(strftime(s.DispatchDate, '%Y%m%d') as integer), -1) as DispatchDateKey,
       coalesce(cast(strftime(s.PromisedDeliveryDate, '%Y%m%d') as integer), -1) as PromisedDateKey,
       coalesce(cast(strftime(s.ArrivalDate, '%Y%m%d') as integer), -1) as ArrivalDateKey,
       s.DispatchDate, s.PromisedDeliveryDate, s.ArrivalDate,
       s.ColdChainRequiredFlag, s.ShippedPacks, s.ReceivedPacks, s.DamagedPacks, s.ShortPacks,
       s.DistanceMiles, s.TransitHours,
       s.ShippedPacks * s.DistanceMiles as PackMiles,
       round(s.DistanceMiles * s.ShippedPacks / nullif(sp.ShipmentPacks, 0), 2) as AllocatedMiles,
       greatest(datediff('day', s.PromisedDeliveryDate, s.ArrivalDate), 0) as DelayDays,
       case when s.OnTimeFlag = 'Yes' then 1 else 0 end as OnTimeFlag,
       case when s.InFullFlag = 'Yes' then 1 else 0 end as InFullFlag,
       case when s.OTIFFlag = 'Yes' then 1 else 0 end as OTIFFlag,
       s.FreightCostUSD,
       s.CarrierReportedExcursion, s.DeliveryExceptionReason,
       coalesce(se.LoggerReadings, 0) as LoggerReadings,
       se.MinTransitTempC, se.MaxTransitTempC, se.MaxTransitHumidityPct, se.MaxShockG,
       coalesce(se.ShockEvents, 0) as ShockEvents,
       coalesce(x.SensorExcursionReadings, 0) as SensorExcursionReadings,
       coalesce(x.SensorExcursionMinutes, 0) as SensorExcursionMinutes,
       coalesce(x.MaxTempDeviationC, 0) as MaxTempDeviationC,
       coalesce(x.CriticalReadings, 0) as CriticalExcursionReadings,
       case when l.WarehouseLotID is null then 'Not yet received'
            when se.LoggerReadings is null then 'Received - no logger data'
            else 'Fully traced' end as TraceStatus
from staging.p3_shipment_line s
left join ship_packs sp using (ShipmentID)
left join staging.p3_lot_receipt l on l.ShipmentID = s.ShipmentID and l.LineNo = s.LineNo
left join sensor se on se.ShipmentID = s.ShipmentID
left join exc x on x.ShipmentID = s.ShipmentID and x.MedicineID = s.MedicineID
left join dwh.dim_vehicle ve on ve.VehicleID = s.VehicleID
left join dwh.dim_facility fo on fo.FacilityID = s.OriginPlantID
left join dwh.dim_facility fd on fd.FacilityID = s.DestinationWarehouseID
left join dwh.dim_medicine m
  on m.MedicineID = s.MedicineID and s.DispatchDate between m.EffectiveFromDate and m.EffectiveToDate
qualify row_number() over (partition by s.ShipmentID, s.LineNo order by m.EffectiveFromDate desc nulls last) = 1;
