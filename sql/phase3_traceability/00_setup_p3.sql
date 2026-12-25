-- =====================================================================
-- PHASE 3 SETUP : End-to-End Traceability & Cold Chain Performance mart
-- Persistent objects only (never dropped): micro-batch watermark/audit tables,
-- the three new conformed dimensions and the two date-partitioned facts.
-- Dim_Medicine and Dim_Date are the conformed Phase 1 dimensions (dwh.dim_medicine,
-- dwh.dim_date); Phase 3 only extends Dim_Date with missing days.
-- =====================================================================
create schema if not exists staging;

-- files already folded into the Phase 3 facts, with the event-date range each one covers
create table if not exists audit.p3_processed_files (
    table_name varchar, source_file varchar, file_sha256 varchar,
    min_date date, max_date date, processed_run_id varchar, processed_at timestamp);
-- the plan of the micro-batch in flight: files it will commit and dates it must rebuild
create table if not exists audit.p3_pending_files (
    table_name varchar, source_file varchar, file_sha256 varchar,
    min_date date, max_date date, run_id varchar);
create table if not exists audit.p3_pending_dates (PendingDate date, run_id varchar, reason varchar);
create table if not exists audit.p3_refresh_history (
    refresh_seq integer, run_id varchar, refreshed_at_utc timestamp, batch_mode varchar,
    partitions_rebuilt integer, readings_processed bigint, hourly_rows bigint,
    excursion_events bigint, shipment_lines bigint, dq_passed integer, dq_total integer);

-- ---------- Dim_Facility : plants and warehouses (SCD Type 1, persistent keys)
create sequence if not exists dwh.seq_facility start 1;
create table if not exists dwh.dim_facility (
    FacilityKey integer, FacilityID varchar(20), FacilityGLN varchar(13), FacilityName varchar(100),
    FacilityType varchar(30), City varchar(60), State varchar(10), CountryCode varchar(5),
    Region varchar(20), Latitude double, Longitude double);

-- ---------- Dim_Vehicle : carrier x transport mode (the transport unit a shipment rides in)
create sequence if not exists dwh.seq_vehicle start 1;
create table if not exists dwh.dim_vehicle (
    VehicleKey integer, VehicleID varchar(40), CarrierID varchar(20), CarrierName varchar(100),
    TransportMode varchar(30), RefrigeratedFlag varchar(3));

-- ---------- Dim_Device : IoT loggers (warehouse-zone and in-transit)
create sequence if not exists dwh.seq_device start 1;
create table if not exists dwh.dim_device (
    DeviceKey integer, DeviceID varchar(30), DeviceType varchar(50), AssetType varchar(20),
    WarehouseID varchar(20), StorageZoneID varchar(30), StorageClass varchar(12), ShipmentID varchar(30),
    ThresholdMinTempC double, ThresholdMaxTempC double, ThresholdMaxHumidityPct double,
    SourceStream varchar(60), FirstReadingUTC timestamp, LastReadingUTC timestamp);

-- ---------- Fact: hourly thermal exposure (grain = device x hour), partitioned by EventDate
create table if not exists dwh.fact_p3_thermal_exposure_hourly (
    EventHour timestamp, EventDate date, DateKey integer, HourOfDay integer,
    DeviceKey integer, FacilityKey integer, VehicleKey integer,
    DeviceID varchar, AssetType varchar, StorageClass varchar, StorageZoneID varchar, ShipmentID varchar,
    ReadingCount integer, MonitoredMinutes integer,
    AvgTempC double, MinTempC double, MaxTempC double, AvgHumidityPct double, MaxHumidityPct double,
    AllowedMinTempC double, AllowedMaxTempC double, AllowedMaxHumidityPct double,
    MedicinesExposed integer, PacksExposed bigint, MedicinesBreached integer, PacksAtRisk bigint,
    ExcursionReadings integer, TempExcursionMinutes integer, HumidityExcursionMinutes integer,
    DegreeMinutes double, MaxTempDeviationC double,
    DeviceAlertReadings integer, ShockEvents integer, MaxShockG double, LateReadings integer,
    ExposureStatus varchar);

-- ---------- Fact: excursion events (grain = reading x exposed medicine outside its limits)
create table if not exists dwh.fact_p3_excursion_event (
    SensorReadingID varchar, EventTs timestamp, EventDate date, DateKey integer, HourOfDay integer,
    MedicineKey integer, MedicineID varchar, DeviceKey integer, FacilityKey integer, VehicleKey integer,
    AssetType varchar, StorageClass varchar, StorageZoneID varchar, ShipmentID varchar,
    TemperatureC double, RelativeHumidityPct double,
    AllowedMinTempC double, AllowedMaxTempC double, AllowedMaxHumidityPct double,
    TempBreachFlag smallint, HumidityBreachFlag smallint, TempDeviationC double, HumidityDeviationPct double,
    ExposureMinutes integer, PacksExposed bigint, Severity varchar, LoggerAlerted varchar);
