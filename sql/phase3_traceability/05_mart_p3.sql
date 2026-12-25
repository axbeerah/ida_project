-- =====================================================================
-- PHASE 3 MART : traceability and cold-chain performance views (exported to exports/p3_*.csv)
-- =====================================================================

-- hourly thermal exposure with conformed attributes (one row per logger per hour)
create or replace view mart.p3_thermal_exposure_hourly as
select f.EventHour, f.EventDate, d.YearMonth, f.HourOfDay,
       case when f.AssetType = 'Shipment' then 'In-transit' else 'Warehouse zone' end as LocationType,
       fa.FacilityID as WarehouseID, fa.FacilityName as WarehouseName, fa.Region,
       f.StorageZoneID, f.StorageClass, f.ShipmentID,
       v.VehicleID, v.CarrierName, v.TransportMode, f.DeviceID,
       f.ReadingCount, f.MonitoredMinutes, f.AvgTempC, f.MinTempC, f.MaxTempC, f.AvgHumidityPct, f.MaxHumidityPct,
       f.AllowedMinTempC, f.AllowedMaxTempC, f.AllowedMaxHumidityPct,
       f.MedicinesExposed, f.PacksExposed, f.MedicinesBreached, f.PacksAtRisk,
       f.ExcursionReadings, f.TempExcursionMinutes, f.HumidityExcursionMinutes,
       f.DegreeMinutes, f.MaxTempDeviationC, f.DeviceAlertReadings, f.ShockEvents, f.MaxShockG,
       f.LateReadings, f.ExposureStatus
from dwh.fact_p3_thermal_exposure_hourly f
join dwh.dim_date d on d.DateKey = f.DateKey
left join dwh.dim_facility fa on fa.FacilityKey = f.FacilityKey
left join dwh.dim_vehicle v on v.VehicleKey = f.VehicleKey;

-- the hourly log that matters operationally: every hour with an excursion or a logger alert
create or replace view mart.p3_thermal_exposure_log as
select * from mart.p3_thermal_exposure_hourly where ExposureStatus <> 'In range';

-- dynamic range validation outcome per medicine and location type
create or replace view mart.p3_range_validation_medicine as
select m.MedicineID, m.GenericName, m.ColdChainFlag,
       m.StorageMinTempC::double as AllowedMinTempC, m.StorageMaxTempC::double as AllowedMaxTempC,
       m.MaxHumidityPct::double as AllowedMaxHumidityPct,
       case when e.AssetType = 'Shipment' then 'In-transit' else 'Warehouse zone' end as LocationType,
       count(*) as ExcursionReadings,
       count(*) filter (where e.TempBreachFlag = 1) as TempBreachReadings,
       count(*) filter (where e.HumidityBreachFlag = 1) as HumidityBreachReadings,
       count(*) filter (where e.Severity = 'Critical') as CriticalReadings,
       sum(e.ExposureMinutes) as ExcursionMinutes,
       max(e.TempDeviationC) as MaxTempDeviationC,
       max(e.HumidityDeviationPct) as MaxHumidityDeviationPct,
       max(e.PacksExposed) as PeakPacksExposed,
       min(e.EventDate) as FirstExcursionDate, max(e.EventDate) as LastExcursionDate
from dwh.fact_p3_excursion_event e
join dwh.dim_medicine m on m.MedicineKey = e.MedicineKey
group by all;

-- excursion summary by warehouse zone (logger) and by vehicle (carrier x mode)
create or replace view mart.p3_excursion_summary as
with hourly as (
    select case when f.AssetType = 'Shipment' then 'In-transit' else 'Warehouse zone' end as LocationType,
           case when f.AssetType = 'Shipment' then v.CarrierName else fa.FacilityName end as LocationGroup,
           case when f.AssetType = 'Shipment' then v.CarrierName || ' - ' || v.TransportMode
                else f.StorageZoneID end as Location,
           case when f.AssetType = 'Shipment' then v.VehicleID else f.StorageZoneID end as LocationKey,
           f.StorageClass,
           case when f.AssetType = 'Shipment' then v.TransportMode else fa.Region end as RegionOrMode,
           f.*
    from dwh.fact_p3_thermal_exposure_hourly f
    left join dwh.dim_facility fa on fa.FacilityKey = f.FacilityKey
    left join dwh.dim_vehicle v on v.VehicleKey = f.VehicleKey
),
events as (
    select case when e.AssetType = 'Shipment' then v.VehicleID else e.StorageZoneID end as LocationKey,
           count(*) as ExcursionEvents,
           count(*) filter (where e.Severity = 'Critical') as CriticalEvents,
           count(distinct e.MedicineID) as MedicinesAffected,
           count(distinct e.ShipmentID) as ShipmentsAffected
    from dwh.fact_p3_excursion_event e
    left join dwh.dim_vehicle v on v.VehicleKey = e.VehicleKey
    group by 1
)
select h.LocationType, h.LocationGroup, h.Location, h.LocationKey, h.RegionOrMode,
       any_value(h.StorageClass) as StorageClass,
       count(*) as MonitoredHours,
       sum(h.ReadingCount) as Readings,
       count(*) filter (where h.ExposureStatus like '%excursion%') as ExcursionHours,
       sum(h.TempExcursionMinutes) as TempExcursionMinutes,
       sum(h.HumidityExcursionMinutes) as HumidityExcursionMinutes,
       round(sum(h.DegreeMinutes), 1) as DegreeMinutes,
       max(h.MaxTempDeviationC) as MaxTempDeviationC,
       min(h.MinTempC) as MinTempC, max(h.MaxTempC) as MaxTempC, max(h.MaxHumidityPct) as MaxHumidityPct,
       coalesce(any_value(e.ExcursionEvents), 0) as ExcursionEvents,
       coalesce(any_value(e.CriticalEvents), 0) as CriticalEvents,
       coalesce(any_value(e.MedicinesAffected), 0) as MedicinesAffected,
       coalesce(any_value(e.ShipmentsAffected), 0) as ShipmentsAffected,
       max(h.PacksAtRisk) as PeakPacksAtRisk,
       sum(h.DeviceAlertReadings) as LoggerAlertReadings,
       sum(h.ShockEvents) as ShockEvents,
       round(100.0 * count(*) filter (where h.ExposureStatus like '%excursion%') / count(*), 2) as ExcursionHourPct
from hourly h
left join events e on e.LocationKey = h.LocationKey
group by h.LocationType, h.LocationGroup, h.Location, h.LocationKey, h.RegionOrMode;

-- warehouse / in-transit excursion heatmap: location x hour of day
create or replace view mart.p3_excursion_heatmap as
select case when f.AssetType = 'Shipment' then 'In-transit' else 'Warehouse zone' end as LocationType,
       case when f.AssetType = 'Shipment' then v.CarrierName || ' - ' || v.TransportMode
            else fa.FacilityName || ' (' || f.StorageClass || ')' end as Location,
       f.HourOfDay,
       count(*) as MonitoredHours,
       count(*) filter (where f.ExposureStatus like '%excursion%') as ExcursionHours,
       sum(f.TempExcursionMinutes) as TempExcursionMinutes,
       sum(f.HumidityExcursionMinutes) as HumidityExcursionMinutes,
       round(sum(f.DegreeMinutes), 1) as DegreeMinutes,
       count(*) filter (where f.DeviceAlertReadings > 0) as LoggerAlertHours,
       sum(f.ShockEvents) as ShockEvents,
       round(100.0 * count(*) filter (where f.ExposureStatus like '%excursion%') / count(*), 2) as ExcursionHourPct
from dwh.fact_p3_thermal_exposure_hourly f
left join dwh.dim_facility fa on fa.FacilityKey = f.FacilityKey
left join dwh.dim_vehicle v on v.VehicleKey = f.VehicleKey
group by all;

-- end-to-end trace per shipment line (SSCC -> manufacturing order -> batch -> warehouse lot)
create or replace view mart.p3_shipment_traceability as
select t.ShipmentID, t.LineNo, t.SSCC18, t.ManufacturingOrderID, t.ProductionBatchID, t.WarehouseLotID,
       t.MedicineID, m.GenericName, m.ColdChainFlag, t.ColdChainRequiredFlag,
       fo.FacilityName as OriginPlant, fd.FacilityID as DestinationWarehouseID, fd.FacilityName as DestinationWarehouse,
       fd.Region as DestinationRegion, v.VehicleID, v.CarrierID, v.CarrierName, v.TransportMode,
       t.DispatchDate, t.PromisedDeliveryDate, t.ArrivalDate, strftime(t.DispatchDate, '%Y-%m') as DispatchMonth,
       t.ShippedPacks, t.ReceivedPacks, t.DamagedPacks, t.ShortPacks,
       t.DistanceMiles, t.AllocatedMiles, t.PackMiles, t.TransitHours, t.DelayDays,
       t.OnTimeFlag, t.InFullFlag, t.OTIFFlag, t.FreightCostUSD,
       round(t.FreightCostUSD / nullif(t.ShippedPacks, 0), 4) as FreightCostPerPackUSD,
       t.CarrierReportedExcursion, t.DeliveryExceptionReason,
       t.LoggerReadings, t.MinTransitTempC, t.MaxTransitTempC, t.MaxTransitHumidityPct, t.MaxShockG, t.ShockEvents,
       t.SensorExcursionReadings, t.SensorExcursionMinutes, t.MaxTempDeviationC, t.CriticalExcursionReadings,
       case when t.SensorExcursionReadings > 0 then 1 else 0 end as SensorExcursionFlag,
       t.TraceStatus
from dwh.fact_p3_shipment_trace t
left join dwh.dim_medicine m on m.MedicineKey = t.MedicineKey
left join dwh.dim_facility fo on fo.FacilityKey = t.OriginFacilityKey
left join dwh.dim_facility fd on fd.FacilityKey = t.DestinationFacilityKey
left join dwh.dim_vehicle v on v.VehicleKey = t.VehicleKey;

-- carrier OTIF and freight cost efficiency (vehicle = carrier x transport mode)
create or replace view mart.p3_carrier_otif as
with lines as (select * from mart.p3_shipment_traceability),
ship as (
    select VehicleID, ShipmentID, any_value(DistanceMiles) as DistanceMiles,
           max(SensorExcursionFlag) as SensorExcursion,
           max(case when CarrierReportedExcursion = 'Yes' then 1 else 0 end) as CarrierReported
    from lines group by 1, 2
),
ship_agg as (
    select VehicleID, count(*) as Shipments, sum(DistanceMiles) as ShipmentMiles,
           sum(SensorExcursion) as SensorExcursionShipments, sum(CarrierReported) as CarrierReportedShipments
    from ship group by 1
),
mode_cost as (
    select TransportMode, sum(FreightCostUSD) / nullif(sum(PackMiles), 0) as ModeCostPerPackMile
    from lines group by 1
)
select l.CarrierID, l.CarrierName, l.TransportMode, l.VehicleID,
       any_value(s.Shipments) as Shipments, count(*) as ShipmentLines,
       sum(l.OnTimeFlag) as OnTimeLines, sum(l.InFullFlag) as InFullLines, sum(l.OTIFFlag) as OTIFLines,
       round(100.0 * sum(l.OnTimeFlag) / count(*), 2) as OnTimePct,
       round(100.0 * sum(l.InFullFlag) / count(*), 2) as InFullPct,
       round(100.0 * sum(l.OTIFFlag) / count(*), 2) as OTIFPct,
       sum(l.ShippedPacks) as ShippedPacks, sum(l.DamagedPacks) as DamagedPacks, sum(l.ShortPacks) as ShortPacks,
       round(avg(l.TransitHours), 1) as AvgTransitHours,
       round(avg(l.DelayDays) filter (where l.DelayDays > 0), 2) as AvgDelayDaysWhenLate,
       sum(l.FreightCostUSD) as FreightCostUSD,
       round(sum(l.FreightCostUSD) / nullif(sum(l.ShippedPacks), 0), 4) as FreightCostPerPackUSD,
       round(sum(l.FreightCostUSD) / nullif(any_value(s.ShipmentMiles), 0), 2) as FreightCostPerMileUSD,
       round(1000 * sum(l.FreightCostUSD) / nullif(sum(l.PackMiles), 0), 4) as CostPer1000PackMilesUSD,
       round(100.0 * (sum(l.FreightCostUSD) / nullif(sum(l.PackMiles), 0)) / nullif(any_value(mc.ModeCostPerPackMile), 0), 1)
           as CostIndexVsModeAvg,
       count(*) filter (where l.ColdChainRequiredFlag = 'Yes') as ColdChainLines,
       any_value(s.SensorExcursionShipments) as SensorExcursionShipments,
       any_value(s.CarrierReportedShipments) as CarrierReportedExcursionShipments
from lines l
join ship_agg s using (VehicleID)
left join mode_cost mc on mc.TransportMode = l.TransportMode
group by l.CarrierID, l.CarrierName, l.TransportMode, l.VehicleID;
