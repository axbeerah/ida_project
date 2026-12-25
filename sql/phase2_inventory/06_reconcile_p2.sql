-- Phase 2 reconciliation gates: the facts and marts must agree with staging, not only load.
create temp table p2_reconcile(check_name varchar, failed_rows bigint);

-- P2_DQ_08: the delivery fact holds each staged shipment line exactly once, with the same packs
insert into p2_reconcile
select 'P2_DQ_08', count(*)
from (select ShipmentID, LineNo, count(*) as n, sum(ShippedPacks) as packs
      from dwh.fact_manufacturer_delivery group by 1, 2) f
full join staging.stg_manufacturer_delivery s
  on s.ShipmentID = f.ShipmentID and s.LineNo = f.LineNo
where f.ShipmentID is null or s.ShipmentID is null or f.n <> 1 or f.packs <> s.ShippedPacks;

-- P2_DQ_09: the manufacturing fact holds each staged order exactly once
insert into p2_reconcile
select 'P2_DQ_09', count(*)
from (select ManufacturingOrderID, count(*) as n, sum(ReleasedQuantityPacks) as packs
      from dwh.fact_manufacturing group by 1) f
full join staging.stg_manufacturing s on s.ManufacturingOrderID = f.ManufacturingOrderID
where f.ManufacturingOrderID is null or s.ManufacturingOrderID is null or f.n <> 1
   or f.packs <> s.ReleasedQuantityPacks;

-- P2_DQ_10: LotKey and BatchWarehouseKey both lead back to the lot named in the source row
insert into p2_reconcile
select 'P2_DQ_10', count(*)
from staging.stg_warehouse_snapshot s
left join dwh.fact_inventory_snapshot f on f.InventorySnapshotID = s.InventorySnapshotID
left join dwh.dim_lot l on l.LotKey = f.LotKey
left join dwh.dim_batch_lot_warehouse b on b.BatchWarehouseKey = f.BatchWarehouseKey
where l.WarehouseLotID is distinct from s.WarehouseLotID
   or b.WarehouseLotID is distinct from s.WarehouseLotID;

-- P2_DQ_11: both stock marts add up to the latest closing stock of all lots (difference in packs)
insert into p2_reconcile
select 'P2_DQ_11', abs(lots - monitor) + abs(lots - expiry)
from (select
    (select coalesce(sum(q), 0) from (
        select arg_max(ClosingQuantityPacks, SnapshotDate) as q
        from staging.stg_warehouse_snapshot group by WarehouseLotID)) as lots,
    (select coalesce(sum(ClosingQuantityPacks), 0) from mart.p2_stockout_overstock_monitor) as monitor,
    (select coalesce(sum(ClosingQuantityPacks), 0) from mart.p2_near_expiry_matrix) as expiry);

insert into audit.dq_results
select 'p2_' || strftime(current_timestamp, '%Y%m%d%H%M%S'),
       '06_reconcile_p2.sql', check_name, 'blocking', failed_rows,
       case when failed_rows = 0 then 'PASS' else 'FAIL' end,
       current_timestamp
from p2_reconcile;

select cast(
    case when sum(failed_rows) > 0
         then 'P2 reconciliation failed: ' || string_agg(check_name, ', ' order by check_name)
                                                filter (where failed_rows > 0)
         else '0' end as integer) as blocked
from p2_reconcile;
