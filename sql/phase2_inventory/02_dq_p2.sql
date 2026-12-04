create temp table p2_dq_checks(check_name varchar, failed_rows bigint);
delete from p2_dq_checks;

insert into p2_dq_checks
select 'P2_DQ_01',
       count(*)
from staging.stg_manufacturing
where ExpiryDate is not null
  and coalesce(ActualCompletionDate, PlannedCompletionDate) is not null
  and ExpiryDate <= coalesce(ActualCompletionDate, PlannedCompletionDate);

insert into p2_dq_checks
select 'P2_DQ_02',
       count(*)
from staging.stg_manufacturing
where ManufacturingOrderID is null
   or ProductionBatchID is null
   or MedicineID is null
   or coalesce(ActualQuantityPacks, -1) < 0
   or coalesce(ReleasedQuantityPacks, -1) < 0
   or coalesce(RejectedQuantityPacks, -1) < 0;

insert into p2_dq_checks
select 'P2_DQ_03',
       count(*)
from staging.stg_manufacturer_delivery
where ShipmentID is null
   or LineNo is null
   or (ArrivalDate is not null and DispatchDate is not null and ArrivalDate < DispatchDate)
   or ShippedPacks < 0
   or ReceivedPacks < 0
   or (ArrivalDate is not null and ShippedPacks < ReceivedPacks);

insert into p2_dq_checks
select 'P2_DQ_04',
       count(*)
from staging.stg_warehouse_snapshot
where OpeningQuantityPacks < 0
   or ReceivedQuantityPacks < 0
   or PutawayQuantityPacks < 0
   or QuarantineQuantityPacks < 0
   or AvailableQuantityPacks < 0
   or ReservedQuantityPacks < 0
   or PickedQuantityPacks < 0
   or ShippedQuantityPacks < 0
   or TransferInQuantityPacks < 0
   or TransferOutQuantityPacks < 0
   or DamagedQuantityPacks < 0
   or ExpiredQuantityPacks < 0
   or ClosingQuantityPacks < 0
   or AllocatedBinCapacityPacks < 0
   or WarehouseTotalCapacityPacks < 0;

insert into p2_dq_checks
select 'P2_DQ_05',
       count(*)
from staging.stg_warehouse_snapshot
where OpeningQuantityPacks
      + ReceivedQuantityPacks
      - ShippedQuantityPacks
      - DamagedQuantityPacks
      - ExpiredQuantityPacks
      - TransferOutQuantityPacks
      + TransferInQuantityPacks
      + AdjustmentQuantityPacks
      <> ClosingQuantityPacks;

insert into audit.dq_results
select 'p2_' || strftime(current_timestamp, '%Y%m%d%H%M%S'),
       '02_dq_p2.sql',
       check_name,
       'blocking',
       failed_rows,
       case when failed_rows = 0 then 'PASS' else 'FAIL' end,
       current_timestamp
from p2_dq_checks;

-- DuckDB has no RAISE statement; conversion of the check name raises SQL conversion
-- error only when at least one blocking check is failed.
select cast(
    case
        when sum(failed_rows) > 0
        then 'P2 DQ failed: ' || string_agg(check_name, ', ' order by check_name)
        else '0'
    end as integer
) as blocked
from p2_dq_checks
where failed_rows > 0 or true;
