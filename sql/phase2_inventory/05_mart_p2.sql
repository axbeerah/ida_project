create or replace view mart.p2_stockout_overstock_monitor as
with latest as (
    select *
    from staging.stg_warehouse_snapshot s
    qualify row_number() over (
        partition by WarehouseID, MedicineID
        order by SnapshotDate desc
    ) = 1
),
outflow as (
    select
        WarehouseID,
        MedicineID,
        coalesce(sum(ShippedQuantityPacks), 0)::decimal(18,4)
            / greatest(count(distinct SnapshotDate), 1) as AvgDailyOutflow
    from staging.stg_warehouse_snapshot
    group by WarehouseID, MedicineID
),
in_transit as (
    select
        DestinationWarehouseID as WarehouseID,
        MedicineID,
        coalesce(sum(greatest(ShippedPacks - ReceivedPacks, 0)), 0)::bigint as InTransitPacks
    from staging.stg_manufacturer_delivery
    where ArrivalDate is null or ArrivalDate >= current_date
    group by DestinationWarehouseID, MedicineID
),
deduped as (
    select
        l.WarehouseID,
        l.MedicineID,
        l.ClosingQuantityPacks,
        coalesce(o.AvgDailyOutflow, 0)::decimal(18,4) as AvgDailyOutflow,
        coalesce(t.InTransitPacks, 0) as InTransitPacks,
        case
            when coalesce(o.AvgDailyOutflow, 0) = 0 then null
            else l.ClosingQuantityPacks / o.AvgDailyOutflow
        end::decimal(18,2) as DaysOfCover
    from latest l
    left join outflow o on o.WarehouseID = l.WarehouseID and o.MedicineID = l.MedicineID
    left join in_transit t on t.WarehouseID = l.WarehouseID and t.MedicineID = l.MedicineID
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
        when DaysOfCover is not null and DaysOfCover <= 14 then 'Critical Low'
        when DaysOfCover is not null and DaysOfCover > 90 then 'Overstock'
        else 'Optimal'
    end as Status
from deduped;

create or replace view mart.p2_near_expiry_matrix as
with active_medicine as (
    select *
    from dwh.dim_medicine
    where CurrentFlag = 'Yes' and MedicineKey <> -1
),
latest_snapshot as (
    select
        w.WarehouseID,
        w.MedicineID,
        max(w.SnapshotDate) as SnapshotDate
    from staging.stg_warehouse_snapshot w
    group by w.WarehouseID, w.MedicineID
),
aggregated as (
    select
        l.WarehouseID,
        l.MedicineID,
        l.SnapshotDate,
        min(datediff('day', w.SnapshotDate, w.BatchExpiryDate)) as DaysRemainingShelfLife,
        sum(w.ClosingQuantityPacks) as ClosingQuantityPacks
    from latest_snapshot l
    join staging.stg_warehouse_snapshot w
      on w.WarehouseID = l.WarehouseID
     and w.MedicineID = l.MedicineID
     and w.SnapshotDate = l.SnapshotDate
    group by l.WarehouseID, l.MedicineID, l.SnapshotDate
)
select
    d.WarehouseID,
    d.MedicineID,
    d.SnapshotDate,
    d.DaysRemainingShelfLife,
    case
        when d.DaysRemainingShelfLife <= 0 then 'Expired (<=0d)'
        when d.DaysRemainingShelfLife <= 30 then 'Critical (1-30d)'
        when d.DaysRemainingShelfLife <= 60 then 'Warning (31-60d)'
        when d.DaysRemainingShelfLife <= 90 then 'Watchlist (61-90d)'
        else 'Healthy (>90d)'
    end as ShelfLifeBucket,
    coalesce(d.ClosingQuantityPacks, 0)
        * coalesce(m.WholesalePriceUSD, m.RecommendedRetailPriceUSD, 0)::decimal(18,2)
        as FinancialAtRiskUSD
from aggregated d
left join active_medicine m on m.MedicineID = d.MedicineID;

create or replace view mart.p2_fefo_compliance as
with dispatches as (
    select
        SnapshotDate,
        WarehouseID,
        MedicineID,
        ProductionBatchID,
        BatchExpiryDate,
        ShippedQuantityPacks
    from staging.stg_warehouse_snapshot
    where ShippedQuantityPacks > 0
),
events as (
    select
        d.*,
        exists(
            select 1
            from staging.stg_warehouse_snapshot older
            where older.WarehouseID = d.WarehouseID
              and older.MedicineID = d.MedicineID
              and older.SnapshotDate = d.SnapshotDate
              and older.ProductionBatchID <> d.ProductionBatchID
              and older.ClosingQuantityPacks > 0
              and older.BatchExpiryDate < d.BatchExpiryDate
        ) as FefoViolation
    from dispatches d
),
warehouse_pct as (
    select
        WarehouseID,
        MedicineID,
        SnapshotDate,
        count(*) as DispatchEventCount,
        sum(case when FefoViolation then 1 else 0 end) as ViolationCount,
        100.0 * (1.0 - cast(sum(case when FefoViolation then 1 else 0 end) as decimal)
                      / nullif(count(*), 0)) as FEFOCompliancePct,
        case when bool_or(FefoViolation) then 'FAIL' else 'PASS' end as FEFOFlag
    from events
    group by WarehouseID, MedicineID, SnapshotDate
),
latest as (
    select *
    from warehouse_pct
    qualify row_number() over (
        partition by WarehouseID, MedicineID
        order by SnapshotDate desc
    ) = 1
)
select
    WarehouseID,
    MedicineID,
    SnapshotDate,
    DispatchEventCount,
    ViolationCount,
    FEFOCompliancePct,
    FEFOFlag
from latest;
