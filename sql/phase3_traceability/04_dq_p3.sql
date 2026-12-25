-- =====================================================================
-- PHASE 3 DATA QUALITY : each statement returns (check_name, severity, failed_rows).
-- 'error' fails the micro-batch before its watermark is committed (so it is retried);
-- 'warn' is logged only. Results land in audit.dq_results (check_file = 04_dq_p3.sql).
-- =====================================================================
select 'P3_DQ_01 hourly exposure grain unique (DeviceID, EventHour)', 'error', count(*)
from (select DeviceID, EventHour from dwh.fact_p3_thermal_exposure_hourly group by 1, 2 having count(*) > 1);

select 'P3_DQ_02 every IoT reading counted exactly once in the hourly fact', 'error',
       abs((select count(*) from staging.p3_iot_reading where EventTs is not null)
         - (select coalesce(sum(ReadingCount), 0) from dwh.fact_p3_thermal_exposure_hourly));

select 'P3_DQ_03 hourly fact keys resolve (Device, Facility, DimDate)', 'error', count(*)
from dwh.fact_p3_thermal_exposure_hourly f
where f.DeviceKey = -1 or f.FacilityKey = -1
   or not exists (select 1 from dwh.dim_date d where d.DateKey = f.DateKey);

select 'P3_DQ_04 in-transit hours linked to a vehicle', 'warn', count(*)
from dwh.fact_p3_thermal_exposure_hourly where AssetType = 'Shipment' and VehicleKey = -1;

select 'P3_DQ_05 excursion events resolve to a Dim_Medicine version', 'error', count(*)
from dwh.fact_p3_excursion_event where MedicineKey = -1;

select 'P3_DQ_06 excursion events really lie outside the medicine limits', 'error', count(*)
from dwh.fact_p3_excursion_event
where not (TemperatureC < AllowedMinTempC or TemperatureC > AllowedMaxTempC
           or RelativeHumidityPct > AllowedMaxHumidityPct);

select 'P3_DQ_07 shipment trace grain unique (ShipmentID, LineNo)', 'error', count(*)
from (select ShipmentID, LineNo from dwh.fact_p3_shipment_trace group by 1, 2 having count(*) > 1);

select 'P3_DQ_08 OTIF flag equals OnTime AND InFull', 'error', count(*)
from dwh.fact_p3_shipment_trace where OTIFFlag <> OnTimeFlag * InFullFlag;

select 'P3_DQ_09 shipment trace keys resolve (Medicine, Vehicle, Facilities)', 'error', count(*)
from dwh.fact_p3_shipment_trace
where MedicineKey = -1 or VehicleKey = -1 or OriginFacilityKey = -1 or DestinationFacilityKey = -1;

select 'P3_DQ_10 received shipment lines without logger telemetry', 'warn', count(*)
from dwh.fact_p3_shipment_trace where TraceStatus = 'Received - no logger data';

-- footer metadata only, so the check stays cheap on a 1-5 minute schedule
select 'P3_DQ_11 parquet partitions match the hourly fact row for row', 'error',
       abs((select coalesce(sum(row_group_num_rows), 0) from (select distinct file_name, row_group_id, row_group_num_rows from
               parquet_metadata('{{partition_dir}}/p3_thermal_exposure_hourly/*/*.parquet')))
         - (select count(*) from dwh.fact_p3_thermal_exposure_hourly));

select 'P3_DQ_12 one parquet partition directory per loaded EventDate', 'error',
       abs((select count(distinct regexp_extract(file, 'SnapshotDate=([0-9-]+)', 1))
            from glob('{{partition_dir}}/p3_thermal_exposure_hourly/*/*.parquet'))
         - (select count(distinct EventDate) from dwh.fact_p3_thermal_exposure_hourly));
