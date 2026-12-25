-- =====================================================================
-- PHASE 2 MARTS : stock monitor, near-expiry matrix, FEFO compliance
-- As-of date = last SnapshotDate in staging (never the clock), so the same data always gives
-- the same answer. A position is built from the latest snapshot of EVERY lot: several lots of
-- one medicine can be open in one warehouse at the same time.
-- =====================================================================
create or replace view mart.p2_current_lot as
select
    s.WarehouseID, s.MedicineID, s.ProductionBatchID, s.WarehouseLotID, s.InventoryStatus,
    s.SnapshotDate as LastSnapshotDate,
    a.AsOfDate,
    s.BatchExpiryDate,
    datediff('day', a.AsOfDate, s.BatchExpiryDate) as DaysRemainingShelfLife,
    s.ClosingQuantityPacks
from staging.stg_warehouse_snapshot s
cross join (select max(SnapshotDate) as AsOfDate from staging.stg_warehouse_snapshot) a
qualify row_number() over (partition by s.WarehouseLotID order by s.SnapshotDate desc) = 1;

-- Grain: warehouse x medicine. DaysOfCover uses the average packs shipped per stocked day over
-- the trailing 30 days; a position without a dispatch in that window uses its full history.
create or replace view mart.p2_stockout_overstock_monitor as
with position as (
    select WarehouseID, MedicineID, max(AsOfDate) as AsOfDate,
           sum(ClosingQuantityPacks)::bigint as ClosingQuantityPacks,
           count(*) filter (where ClosingQuantityPacks > 0) as OpenLots
    from mart.p2_current_lot
    group by WarehouseID, MedicineID
),
outflow as (
    select
        s.WarehouseID,
        s.MedicineID,
        sum(s.ShippedQuantityPacks)::double / count(distinct s.SnapshotDate) as HistoryOutflow,
        sum(s.ShippedQuantityPacks) filter (where s.SnapshotDate > p.AsOfDate - 30)::double
            / nullif(count(distinct s.SnapshotDate) filter (where s.SnapshotDate > p.AsOfDate - 30), 0)
            as Trailing30Outflow
    from staging.stg_warehouse_snapshot s
    join position p on p.WarehouseID = s.WarehouseID and p.MedicineID = s.MedicineID
    group by s.WarehouseID, s.MedicineID
),
in_transit as (
    select
        d.DestinationWarehouseID as WarehouseID,
        d.MedicineID,
        sum(d.ShippedPacks)::bigint as InTransitPacks,
        count(*) as InTransitLines
    from staging.stg_manufacturer_delivery d
    cross join (select max(SnapshotDate) as AsOfDate from staging.stg_warehouse_snapshot) a
    where d.DispatchDate <= a.AsOfDate
      and (d.ArrivalDate is null or d.ArrivalDate > a.AsOfDate)
    group by d.DestinationWarehouseID, d.MedicineID
),
scored as (
    select
        p.*,
        coalesce(nullif(o.Trailing30Outflow, 0), o.HistoryOutflow, 0)::decimal(18,4) as AvgDailyOutflow,
        coalesce(t.InTransitPacks, 0) as InTransitPacks,
        coalesce(t.InTransitLines, 0) as InTransitLines
    from position p
    left join outflow o on o.WarehouseID = p.WarehouseID and o.MedicineID = p.MedicineID
    left join in_transit t on t.WarehouseID = p.WarehouseID and t.MedicineID = p.MedicineID
),
covered as (
    select *,
           case when AvgDailyOutflow = 0 then null
                else ClosingQuantityPacks / AvgDailyOutflow end::decimal(18,2) as DaysOfCover
    from scored
)
select
    WarehouseID,
    MedicineID,
    ClosingQuantityPacks,
    AvgDailyOutflow,
    DaysOfCover,
    InTransitPacks,
    case
        when ClosingQuantityPacks <= 0 then 'Stockout'
        when DaysOfCover <= 14 then 'Critical Low'
        when DaysOfCover > 90 then 'Overstock'
        else 'Optimal'
    end as Status,
    OpenLots,
    InTransitLines,
    AsOfDate
from covered;

-- Grain: warehouse x medicine x batch with stock on hand. FinancialAtRiskUSD is the value of
-- batches expiring within 1-90 days; StockValueUSD is the value of every batch.
create or replace view mart.p2_near_expiry_matrix as
with batch as (
    select WarehouseID, MedicineID, ProductionBatchID, max(AsOfDate) as SnapshotDate, BatchExpiryDate,
           min(DaysRemainingShelfLife) as DaysRemainingShelfLife,
           sum(ClosingQuantityPacks)::bigint as ClosingQuantityPacks
    from mart.p2_current_lot
    where ClosingQuantityPacks > 0
    group by WarehouseID, MedicineID, ProductionBatchID, BatchExpiryDate
),
valued as (
    select b.*,
           (b.ClosingQuantityPacks * coalesce(m.WholesalePriceUSD, m.RecommendedRetailPriceUSD, 0))
               ::decimal(18,2) as StockValueUSD
    from batch b
    left join dwh.dim_medicine m
      on m.MedicineID = b.MedicineID and m.CurrentFlag = 'Yes' and m.MedicineKey <> -1
)
select
    WarehouseID,
    MedicineID,
    ProductionBatchID,
    SnapshotDate,
    BatchExpiryDate,
    DaysRemainingShelfLife,
    case
        when DaysRemainingShelfLife <= 0 then 'Expired (<=0d)'
        when DaysRemainingShelfLife <= 30 then 'Critical (1-30d)'
        when DaysRemainingShelfLife <= 60 then 'Warning (31-60d)'
        when DaysRemainingShelfLife <= 90 then 'Watchlist (61-90d)'
        else 'Healthy (>90d)'
    end as ShelfLifeBucket,
    ClosingQuantityPacks,
    StockValueUSD,
    case when DaysRemainingShelfLife between 1 and 90 then StockValueUSD else 0 end::decimal(18,2)
        as FinancialAtRiskUSD
from valued;

-- Grain: one dispatch (lot x day) made while at least two unexpired batches of the medicine were
-- in the warehouse, i.e. while FEFO left a choice. It is a violation when a batch that expires
-- earlier still had stock at the end of the day.
create or replace view mart.p2_fefo_event as
select
    d.InventorySnapshotID, d.SnapshotDate, d.WarehouseID, d.MedicineID,
    d.ProductionBatchID as DispatchedBatchID,
    d.BatchExpiryDate as DispatchedExpiryDate,
    d.ShippedQuantityPacks,
    max(case when o.BatchExpiryDate < d.BatchExpiryDate and o.ClosingQuantityPacks > 0
             then 1 else 0 end) as ViolationFlag,
    min(o.BatchExpiryDate) filter (where o.BatchExpiryDate < d.BatchExpiryDate
                                     and o.ClosingQuantityPacks > 0) as EarlierExpiryDate,
    arg_min(o.ProductionBatchID, o.BatchExpiryDate) filter (where o.BatchExpiryDate < d.BatchExpiryDate
                                     and o.ClosingQuantityPacks > 0) as EarlierExpiryBatchID
from staging.stg_warehouse_snapshot d
join staging.stg_warehouse_snapshot o
  on o.WarehouseID = d.WarehouseID
 and o.MedicineID = d.MedicineID
 and o.SnapshotDate = d.SnapshotDate
 and o.ProductionBatchID <> d.ProductionBatchID
 and o.BatchExpiryDate > o.SnapshotDate
where d.ShippedQuantityPacks > 0
  and d.BatchExpiryDate > d.SnapshotDate
group by all;

-- Grain: warehouse x medicine over the full history. SnapshotDate is the last dispatch date.
-- WMSFlaggedCount is the number of dispatches the source WMS itself flagged as non-compliant.
create or replace view mart.p2_fefo_compliance as
with dispatch as (
    select WarehouseID, MedicineID, max(SnapshotDate) as SnapshotDate,
           count(*) as AllDispatchCount,
           count(*) filter (where FEFOComplianceFlag = 'No') as WMSFlaggedCount
    from staging.stg_warehouse_snapshot
    where ShippedQuantityPacks > 0
    group by WarehouseID, MedicineID
),
scored as (
    select WarehouseID, MedicineID, count(*) as DispatchEventCount,
           sum(ViolationFlag)::bigint as ViolationCount
    from mart.p2_fefo_event
    group by WarehouseID, MedicineID
)
select
    d.WarehouseID,
    d.MedicineID,
    d.SnapshotDate,
    coalesce(s.DispatchEventCount, 0) as DispatchEventCount,
    coalesce(s.ViolationCount, 0) as ViolationCount,
    100.0 * (1.0 - s.ViolationCount::double / s.DispatchEventCount) as FEFOCompliancePct,
    case when s.DispatchEventCount is null then 'NO CHOICE'
         when s.ViolationCount > 0 then 'FAIL' else 'PASS' end as FEFOFlag,
    d.AllDispatchCount,
    d.WMSFlaggedCount
from dispatch d
left join scored s on s.WarehouseID = d.WarehouseID and s.MedicineID = d.MedicineID;
