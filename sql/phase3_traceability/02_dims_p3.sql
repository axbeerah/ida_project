-- =====================================================================
-- PHASE 3 DIMENSIONS : Dim_Facility, Dim_Vehicle, Dim_Device (SCD Type 1, persistent keys,
-- -1 Unknown members) and the conformed Dim_Date extended to every Phase 3 event day.
-- Dim_Medicine is the conformed SCD2 dimension built by the SDI DAG; it is only read here.
-- =====================================================================

-- ---------- Dim_Date : add any day the IoT stream or a shipment touches (same rows as Phase 1/2)
insert into dwh.dim_date
with bounds as (
    select least(min(d0), min(d1)) as d0, greatest(max(d0), max(d1)) as d1
    from (select min(EventTs)::date as d0, max(EventTs)::date as d1 from staging.p3_iot_reading
          union all
          select min(DispatchDate), max(greatest(ArrivalDate, PromisedDeliveryDate)) from staging.p3_shipment_line)
),
days as (select unnest(generate_series(d0, d1, interval 1 day))::date as Date from bounds)
select cast(strftime(Date, '%Y%m%d') as integer), Date, day(Date), dayname(Date), weekofyear(Date),
       month(Date), monthname(Date), 'Q' || quarter(Date), year(Date), strftime(Date, '%Y-%m'),
       case when dayofweek(Date) in (0, 6) then 'Yes' else 'No' end,
       case when month(Date) in (12, 1, 2) then 'Winter' when month(Date) in (3, 4, 5) then 'Spring'
            when month(Date) in (6, 7, 8) then 'Summer' else 'Autumn' end
from days
where Date is not null
  and not exists (select 1 from dwh.dim_date d where d.DateKey = cast(strftime(days.Date, '%Y%m%d') as integer));

-- ---------- Dim_Facility
create or replace temp table p3_facility_src as
with zone_geo as (
    select WarehouseID, round(avg(Latitude), 4) as Lat, round(avg(Longitude), 4) as Lon
    from staging.p3_iot_reading where AssetType = 'WarehouseZone' group by 1
),
-- a plant's position is where its shipment loggers start reporting
plant_geo as (
    select s.OriginPlantID, round(median(r.Latitude), 4) as Lat, round(median(r.Longitude), 4) as Lon
    from (select ShipmentID, arg_min(Latitude, EventTs) as Latitude, arg_min(Longitude, EventTs) as Longitude
          from staging.p3_iot_reading where AssetType = 'Shipment' group by 1) r
    join (select distinct ShipmentID, OriginPlantID from staging.p3_shipment_line) s using (ShipmentID)
    group by 1
),
warehouses as (
    select s.DestinationWarehouseID as FacilityID,
           arg_max(s.DestinationWarehouseGLN, s.DispatchDate) as GLN,
           arg_max(s.DestinationWarehouseName, s.DispatchDate) as FacilityName,
           arg_max(s.DestinationCity, s.DispatchDate) as City,
           arg_max(s.DestinationState, s.DispatchDate) as State,
           arg_max(s.DestinationCountryCode, s.DispatchDate) as CountryCode
    from staging.p3_shipment_line s group by 1
),
plants as (
    select OriginPlantID as FacilityID, arg_max(OriginPlantGLN, DispatchDate) as GLN,
           arg_max(OriginPlantName, DispatchDate) as FacilityName
    from staging.p3_shipment_line group by 1
)
select w.FacilityID, w.GLN as FacilityGLN, coalesce(dw.WarehouseName, w.FacilityName) as FacilityName,
       'Distribution warehouse' as FacilityType, w.City, w.State, coalesce(w.CountryCode, 'US') as CountryCode,
       case when w.State in ('CT','ME','MA','NH','RI','VT','NJ','NY','PA') then 'Northeast'
            when w.State in ('IL','IN','MI','OH','WI','IA','KS','MN','MO','NE','ND','SD') then 'Midwest'
            when w.State in ('AZ','CO','ID','MT','NV','NM','UT','WY','AK','CA','HI','OR','WA') then 'West'
            when w.State is null then 'Unknown' else 'South' end as Region,
       g.Lat as Latitude, g.Lon as Longitude
from warehouses w
left join dwh.dim_warehouse dw on dw.WarehouseID = w.FacilityID
left join zone_geo g on g.WarehouseID = w.FacilityID
union all
select p.FacilityID, p.GLN, p.FacilityName, 'Manufacturing plant', null, null, 'US',
       coalesce(regexp_extract(p.FacilityName, '(Northeast|Central|South|West)', 1), 'Unknown'),
       g.Lat, g.Lon
from plants p left join plant_geo g on g.OriginPlantID = p.FacilityID;

update dwh.dim_facility f set
    FacilityGLN = s.FacilityGLN, FacilityName = s.FacilityName, FacilityType = s.FacilityType,
    City = s.City, State = s.State, CountryCode = s.CountryCode, Region = s.Region,
    Latitude = s.Latitude, Longitude = s.Longitude
from p3_facility_src s where f.FacilityID = s.FacilityID;

insert into dwh.dim_facility
select nextval('dwh.seq_facility'), s.* from (
    select * from p3_facility_src s
    where not exists (select 1 from dwh.dim_facility f where f.FacilityID = s.FacilityID)
    order by FacilityType desc, FacilityID) s;

insert into dwh.dim_facility
select -1, 'UNKNOWN', null, 'Unknown', 'Unknown', null, null, null, 'Unknown', null, null
where not exists (select 1 from dwh.dim_facility where FacilityKey = -1);

-- ---------- Dim_Vehicle : the carrier's transport unit class used on a shipment
create or replace temp table p3_vehicle_src as
select VehicleID, any_value(CarrierID) as CarrierID, arg_max(CarrierName, DispatchDate) as CarrierName,
       any_value(TransportMode) as TransportMode,
       case when any_value(TransportMode) ilike '%refrigerated%' then 'Yes' else 'No' end as RefrigeratedFlag
from staging.p3_shipment_line where VehicleID is not null group by 1;

update dwh.dim_vehicle v set CarrierID = s.CarrierID, CarrierName = s.CarrierName,
    TransportMode = s.TransportMode, RefrigeratedFlag = s.RefrigeratedFlag
from p3_vehicle_src s where v.VehicleID = s.VehicleID;

insert into dwh.dim_vehicle
select nextval('dwh.seq_vehicle'), s.* from (
    select * from p3_vehicle_src s
    where not exists (select 1 from dwh.dim_vehicle v where v.VehicleID = s.VehicleID)
    order by VehicleID) s;

insert into dwh.dim_vehicle
select -1, 'UNKNOWN', 'UNKNOWN', 'Unknown', 'Unknown', 'No'
where not exists (select 1 from dwh.dim_vehicle where VehicleKey = -1);

-- ---------- Dim_Device : one row per logger, latest thresholds win (SCD Type 1)
create or replace temp table p3_device_src as
select DeviceID,
       arg_max(DeviceType, EventTs) as DeviceType,
       arg_max(AssetType, EventTs) as AssetType,
       arg_max(WarehouseID, EventTs) as WarehouseID,
       arg_max(StorageZoneID, EventTs) as StorageZoneID,
       arg_max(StorageClass, EventTs) as StorageClass,
       arg_max(ShipmentID, EventTs) as ShipmentID,
       arg_max(DeviceMinTempC, EventTs) as ThresholdMinTempC,
       arg_max(DeviceMaxTempC, EventTs) as ThresholdMaxTempC,
       arg_max(DeviceMaxHumidityPct, EventTs) as ThresholdMaxHumidityPct,
       arg_max(SourceStream, EventTs) as SourceStream,
       min(EventTs) as FirstReadingUTC, max(EventTs) as LastReadingUTC
from staging.p3_iot_reading where DeviceID is not null group by 1;

update dwh.dim_device d set DeviceType = s.DeviceType, AssetType = s.AssetType,
    WarehouseID = s.WarehouseID, StorageZoneID = s.StorageZoneID, StorageClass = s.StorageClass,
    ShipmentID = s.ShipmentID, ThresholdMinTempC = s.ThresholdMinTempC,
    ThresholdMaxTempC = s.ThresholdMaxTempC, ThresholdMaxHumidityPct = s.ThresholdMaxHumidityPct,
    SourceStream = s.SourceStream, FirstReadingUTC = s.FirstReadingUTC, LastReadingUTC = s.LastReadingUTC
from p3_device_src s where d.DeviceID = s.DeviceID;

insert into dwh.dim_device
select nextval('dwh.seq_device'), s.* from (
    select * from p3_device_src s
    where not exists (select 1 from dwh.dim_device d where d.DeviceID = s.DeviceID)
    order by AssetType desc, DeviceID) s;

insert into dwh.dim_device (DeviceKey, DeviceID, DeviceType, AssetType)
select -1, 'UNKNOWN', 'Unknown', 'Unknown'
where not exists (select 1 from dwh.dim_device where DeviceKey = -1);
