-- =====================================================================
-- PHASE 3 STAGING : typed views over the append-only raw layer (03, 04, 07).
-- Views, not tables: each micro-batch reads only the partitions it rebuilds.
-- =====================================================================

-- 07 -> one row per IoT reading (latest load wins if a reading ID repeats)
create or replace view staging.p3_iot_reading as
select
    clean_id(SensorReadingID)                         as SensorReadingID,
    clean_id(DeviceID)                                as DeviceID,
    clean_txt(DeviceType)                             as DeviceType,
    clean_txt(AssetType)                              as AssetType,
    nullif(clean_id(ShipmentID), 'NONE')              as ShipmentID,
    nullif(clean_id(WarehouseID), 'NONE')             as WarehouseID,
    nullif(clean_id(StorageZoneID), 'NONE')           as StorageZoneID,
    try_strptime(EventTimestampUTC, '%Y-%m-%dT%H:%M:%SZ')     as EventTs,
    try_strptime(IngestionTimestampUTC, '%Y-%m-%dT%H:%M:%SZ') as IngestionTs,
    try_cast(EventSequenceNumber as integer)          as EventSequenceNumber,
    try_cast(TemperatureC as double)                  as TemperatureC,
    try_cast(RelativeHumidityPct as double)           as RelativeHumidityPct,
    try_cast(Latitude as double)                      as Latitude,
    try_cast(Longitude as double)                     as Longitude,
    try_cast(ShockG as double)                        as ShockG,
    try_cast(StorageMinTempC as double)               as DeviceMinTempC,
    try_cast(StorageMaxTempC as double)               as DeviceMaxTempC,
    try_cast(MaxHumidityPct as double)                as DeviceMaxHumidityPct,
    yes_no(ThresholdBreachFlag)                       as DeviceAlertFlag,
    clean_or(ReadingQuality, 'Unknown')               as ReadingQuality,
    try_cast(DataLatencySeconds as integer)           as DataLatencySeconds,
    yes_no(LateArrivalFlag)                           as LateArrivalFlag,
    clean_txt(SourceStream)                           as SourceStream,
    -- in-transit loggers report hourly, zone loggers every 3 hours: each reading stands for its interval
    case when clean_txt(AssetType) = 'Shipment' then 'IN-TRANSIT'
         when upper(StorageZoneID) like '%-COLD-%' then 'COLD' else 'AMB' end as StorageClass,
    case when clean_txt(AssetType) = 'Shipment' then 60 else 180 end   as IntervalMinutes
from raw.iot_streaming_data
qualify row_number() over (partition by clean_id(SensorReadingID) order by _loaded_at desc) = 1;

-- 03 -> one row per shipment line (ShipmentID + LineNo)
create or replace view staging.p3_shipment_line as
select
    clean_id(ShipmentID)                                  as ShipmentID,
    coalesce(try_cast(ShipmentLineNumber as integer), 1)  as LineNo,
    clean_txt(SSCC18)                                     as SSCC18,
    clean_id(ManufacturingOrderID)                        as ManufacturingOrderID,
    clean_id(ProductionBatchID)                           as ProductionBatchID,
    clean_id(MedicineID)                                  as MedicineID,
    clean_id(OriginPlantID)                               as OriginPlantID,
    clean_txt(OriginPlantGLN)                             as OriginPlantGLN,
    clean_txt(OriginPlantName)                            as OriginPlantName,
    clean_id(DestinationWarehouseID)                      as DestinationWarehouseID,
    clean_txt(DestinationWarehouseGLN)                    as DestinationWarehouseGLN,
    clean_txt(DestinationWarehouseName)                   as DestinationWarehouseName,
    clean_txt(DestinationCity)                            as DestinationCity,
    clean_id(DestinationState)                            as DestinationState,
    clean_id(DestinationCountryCode)                      as DestinationCountryCode,
    clean_id(CarrierID)                                   as CarrierID,
    clean_txt(CarrierName)                                as CarrierName,
    clean_txt(TransportMode)                              as TransportMode,
    clean_id(CarrierID) || '-' || upper(replace(clean_txt(TransportMode), ' ', '-')) as VehicleID,
    yes_no(ColdChainRequiredFlag)                         as ColdChainRequiredFlag,
    try_cast(DispatchDate as date)                        as DispatchDate,
    try_cast(PromisedDeliveryDate as date)                as PromisedDeliveryDate,
    try_cast(ActualDeliveryDate as date)                  as ArrivalDate,
    coalesce(try_cast(ShippedQuantityPacks as integer), 0)  as ShippedPacks,
    coalesce(try_cast(ReceivedQuantityPacks as integer), 0) as ReceivedPacks,
    coalesce(try_cast(DamagedQuantityPacks as integer), 0)  as DamagedPacks,
    coalesce(try_cast(ShortQuantityPacks as integer), 0)    as ShortPacks,
    try_cast(DistanceMiles as double)                     as DistanceMiles,
    try_cast(TransitHours as double)                      as TransitHours,
    yes_no(OnTimeDeliveryFlag)                            as OnTimeFlag,
    yes_no(InFullDeliveryFlag)                            as InFullFlag,
    yes_no(OTIFFlag)                                      as OTIFFlag,
    coalesce(try_cast(FreightCostUSD as decimal(12,2)), 0) as FreightCostUSD,
    yes_no(TemperatureExcursionFlag)                      as CarrierReportedExcursion,
    clean_or(DeliveryExceptionReason, 'None')             as DeliveryExceptionReason
from raw.manufacturer_delivery_data
qualify row_number() over (
    partition by clean_id(ShipmentID), coalesce(try_cast(ShipmentLineNumber as integer), 1)
    order by _loaded_at desc) = 1;

-- 04 -> the warehouse lot each shipment line became (lots map 1:1 to inbound lines)
create or replace view staging.p3_lot_receipt as
select
    clean_id(InboundShipmentID)                           as ShipmentID,
    try_cast(InboundShipmentLineNumber as integer)        as LineNo,
    arg_min(clean_id(WarehouseLotID), try_cast(SnapshotDate as date)) as WarehouseLotID,
    arg_min(clean_id(StorageZoneID), try_cast(SnapshotDate as date))  as ReceivingZoneID,
    min(try_cast(SnapshotDate as date))                   as LotFirstSnapshotDate
from raw.warehouse_data
where nullif(clean_id(InboundShipmentID), 'NONE') is not null
group by 1, 2;

-- 04 -> stock on hand per lot and day, located by warehouse and storage class
-- (zone loggers sit in aisle 01/02 of each class and monitor the whole class)
create or replace view staging.p3_zone_stock as
select
    try_cast(SnapshotDate as date)                        as SnapshotDate,
    clean_id(WarehouseID)                                 as WarehouseID,
    case when upper(StorageZoneID) like '%-COLD-%' then 'COLD' else 'AMB' end as StorageClass,
    clean_id(StorageZoneID)                               as StorageZoneID,
    clean_id(WarehouseLotID)                              as WarehouseLotID,
    clean_id(MedicineID)                                  as MedicineID,
    greatest(coalesce(try_cast(OpeningQuantityPacks as integer), 0),
             coalesce(try_cast(ClosingQuantityPacks as integer), 0)) as PacksOnHand
from raw.warehouse_data
where greatest(coalesce(try_cast(OpeningQuantityPacks as integer), 0),
               coalesce(try_cast(ClosingQuantityPacks as integer), 0)) > 0;
