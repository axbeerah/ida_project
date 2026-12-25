-- Dynamically extend the conformed date dimension across manufacturing and expiry bounds.
create table if not exists dwh.dim_date (
    DateKey integer, Date date, Day bigint, DayName varchar, WeekOfYear bigint,
    Month bigint, MonthName varchar, Quarter varchar, Year bigint, YearMonth varchar,
    WeekendFlag varchar, Season varchar
);

insert into dwh.dim_date
with bounds as (
    select
        coalesce(min(coalesce(ActualCompletionDate, PlannedCompletionDate)), current_date) as d0,
        coalesce(max(ExpiryDate), current_date) as d1
    from staging.stg_manufacturing
),
days as (
    select unnest(generate_series(d0, d1, interval 1 day))::date as Date
    from bounds
)
select
    cast(strftime(Date, '%Y%m%d') as integer),
    Date,
    day(Date),
    dayname(Date),
    weekofyear(Date),
    month(Date),
    monthname(Date),
    'Q' || quarter(Date),
    year(Date),
    strftime(Date, '%Y-%m'),
    case when dayofweek(Date) in (0, 6) then 'Yes' else 'No' end,
    case
        when month(Date) in (12, 1, 2) then 'Winter'
        when month(Date) in (3, 4, 5) then 'Spring'
        when month(Date) in (6, 7, 8) then 'Summer'
        else 'Autumn'
    end
from days
where not exists (
    select 1 from dwh.dim_date d
    where d.DateKey = cast(strftime(Date, '%Y%m%d') as integer)
);

insert into dwh.dim_date
select -1, null, null, 'Unknown', null, null, 'Unknown', 'NA', null, 'Unknown', 'No', 'Unknown'
where not exists (select 1 from dwh.dim_date where DateKey = -1);

create sequence if not exists dwh.seq_batch_lot_warehouse start 1;
create table if not exists dwh.dim_batch_lot_warehouse (
    BatchWarehouseKey integer,
    ProductionBatchID varchar,
    WarehouseLotID varchar,
    WarehouseID varchar,
    MedicineID varchar,
    ManufactureDate date,
    ExpiryDate date,
    TotalShelfLifeDays integer
);

insert into dwh.dim_batch_lot_warehouse
select -1, 'UNKNOWN', 'UNKNOWN', 'UNKNOWN', 'UNKNOWN',
       date '1900-01-01', date '9999-12-31', 0
where not exists (
    select 1 from dwh.dim_batch_lot_warehouse where BatchWarehouseKey = -1
);

create temp table p2_batch_warehouse_source as
select distinct
    w.WarehouseLotID,
    w.ProductionBatchID,
    w.WarehouseID,
    w.MedicineID,
    coalesce(m.ActualCompletionDate, m.PlannedCompletionDate) as ManufactureDate,
    coalesce(w.BatchExpiryDate, m.ExpiryDate) as ExpiryDate,
    datediff(
        'day',
        coalesce(m.ActualCompletionDate, m.PlannedCompletionDate),
        coalesce(w.BatchExpiryDate, m.ExpiryDate)
    ) as TotalShelfLifeDays
from staging.stg_warehouse_snapshot w
left join staging.stg_manufacturing m
  on m.ProductionBatchID = w.ProductionBatchID;

update dwh.dim_batch_lot_warehouse d
set ManufactureDate = s.ManufactureDate,
    ExpiryDate = s.ExpiryDate,
    TotalShelfLifeDays = s.TotalShelfLifeDays,
    WarehouseID = s.WarehouseID,
    MedicineID = s.MedicineID
from p2_batch_warehouse_source s
where d.ProductionBatchID = s.ProductionBatchID
  and d.WarehouseLotID = s.WarehouseLotID;

-- drop members left behind by retracted batches (a removed or regenerated delta file)
delete from dwh.dim_batch_lot_warehouse
where BatchWarehouseKey <> -1
  and not exists (
    select 1
    from p2_batch_warehouse_source s
    where s.ProductionBatchID = dwh.dim_batch_lot_warehouse.ProductionBatchID
      and s.WarehouseLotID = dwh.dim_batch_lot_warehouse.WarehouseLotID
);

insert into dwh.dim_batch_lot_warehouse
select nextval('dwh.seq_batch_lot_warehouse'),
       s.ProductionBatchID, s.WarehouseLotID, s.WarehouseID, s.MedicineID,
       s.ManufactureDate, s.ExpiryDate, s.TotalShelfLifeDays
from p2_batch_warehouse_source s
where not exists (
    select 1
    from dwh.dim_batch_lot_warehouse d
    where d.ProductionBatchID = s.ProductionBatchID
      and d.WarehouseLotID = s.WarehouseLotID
);

create table if not exists dwh.fact_manufacturing (
    ManufacturingFactKey bigint,
    ManufacturingOrderID varchar,
    DateKey integer,
    MedicineKey integer,
    BatchWarehouseKey integer,
    ProductionBatchID varchar,
    PlantID varchar,
    PlannedQuantityPacks integer,
    ActualQuantityPacks integer,
    RejectedQuantityPacks integer,
    ReleasedQuantityPacks integer,
    BatchStatus varchar,
    QualityTestStatus varchar,
    TotalManufacturingCostUSD decimal(12,2)
);

-- Staging always holds the complete history (baseline + every landed batch), so the two
-- supply facts are fully reloaded. Deleting only the orders found in staging used to leave
-- rows of retracted test batches behind for ever.
delete from dwh.fact_manufacturing;

insert into dwh.fact_manufacturing
select
    cast(strftime(coalesce(m.ActualCompletionDate, m.PlannedCompletionDate), '%Y%m%d') as bigint)
        * 100000 + row_number() over (order by m.ManufacturingOrderID),
    m.ManufacturingOrderID,
    coalesce(dd.DateKey, -1),
    coalesce(point.MedicineKey, -1),
    coalesce(blw.BatchWarehouseKey, -1),
    m.ProductionBatchID,
    m.PlantID,
    m.PlannedQuantityPacks,
    m.ActualQuantityPacks,
    m.RejectedQuantityPacks,
    m.ReleasedQuantityPacks,
    m.BatchStatus,
    m.QualityTestStatus,
    m.TotalManufacturingCostUSD
from staging.stg_manufacturing m
left join dwh.dim_date dd
  on dd.Date = coalesce(m.ActualCompletionDate, m.PlannedCompletionDate)
left join dwh.dim_medicine point
  on point.MedicineID = m.MedicineID
 and coalesce(m.ActualCompletionDate, m.PlannedCompletionDate)
     between point.EffectiveFromDate and point.EffectiveToDate
left join (
    select ProductionBatchID, min(BatchWarehouseKey) as BatchWarehouseKey
    from dwh.dim_batch_lot_warehouse
    where BatchWarehouseKey <> -1
    group by ProductionBatchID
) blw on blw.ProductionBatchID = m.ProductionBatchID;

create table if not exists dwh.fact_manufacturer_delivery (
    DeliveryFactKey bigint,
    ShipmentID varchar,
    LineNo integer,
    DispatchDateKey integer,
    ArrivalDateKey integer,
    MedicineKey integer,
    WarehouseKey integer,
    BatchWarehouseKey integer,
    ManufacturingOrderID varchar,
    ProductionBatchID varchar,
    ShippedPacks integer,
    ReceivedPacks integer,
    InboundShortfallPacks integer,
    TransitLeadTimeDays integer
);

delete from dwh.fact_manufacturer_delivery;

insert into dwh.fact_manufacturer_delivery
select
    cast(strftime(coalesce(d.DispatchDate, d.ArrivalDate), '%Y%m%d') as bigint)
        * 10000 + row_number() over (order by d.ShipmentID, d.LineNo),
    d.ShipmentID,
    d.LineNo,
    coalesce(dd.DateKey, -1),
    coalesce(da.DateKey, -1),
    coalesce(point.MedicineKey, -1),
    coalesce(w.WarehouseKey, -1),
    coalesce(lot.BatchWarehouseKey, blw.BatchWarehouseKey, -1),
    d.ManufacturingOrderID,
    d.ProductionBatchID,
    d.ShippedPacks,
    d.ReceivedPacks,
    d.ShippedPacks - d.ReceivedPacks,
    case
        when d.DispatchDate is not null and d.ArrivalDate is not null
        then datediff('day', d.DispatchDate, d.ArrivalDate)
        else null
    end
from staging.stg_manufacturer_delivery d
left join dwh.dim_date dd on dd.Date = d.DispatchDate
left join dwh.dim_date da on da.Date = d.ArrivalDate
left join dwh.dim_medicine point
  on point.MedicineID = d.MedicineID
 and d.DispatchDate between point.EffectiveFromDate and point.EffectiveToDate
left join dwh.dim_warehouse w on w.WarehouseID = d.DestinationWarehouseID
-- Grain guard: both lookups return at most one key per shipment line. The lot received from
-- the line is used first, then the first lot of the same batch in the same warehouse.
left join (
    select w.InboundShipmentID, w.InboundShipmentLineNumber,
           min(b.BatchWarehouseKey) as BatchWarehouseKey
    from (select distinct InboundShipmentID, InboundShipmentLineNumber, ProductionBatchID, WarehouseLotID
          from staging.stg_warehouse_snapshot) w
    join dwh.dim_batch_lot_warehouse b
      on b.ProductionBatchID = w.ProductionBatchID
     and b.WarehouseLotID = w.WarehouseLotID
    group by w.InboundShipmentID, w.InboundShipmentLineNumber
) lot on lot.InboundShipmentID = d.ShipmentID
     and lot.InboundShipmentLineNumber = d.LineNo
left join (
    select ProductionBatchID, WarehouseID, min(BatchWarehouseKey) as BatchWarehouseKey
    from dwh.dim_batch_lot_warehouse
    where BatchWarehouseKey <> -1
    group by ProductionBatchID, WarehouseID
) blw on blw.ProductionBatchID = d.ProductionBatchID
     and blw.WarehouseID = d.DestinationWarehouseID;

-- LotKey is the conformed dwh.dim_lot key (as in the Phase 1 facts). Lots that only exist in
-- Phase 2 batches are added here; the Phase 2 lot dimension gets its own key column.
insert into dwh.dim_lot
select nextval('dwh.seq_lot'), s.* from (
    select WarehouseLotID, any_value(ProductionBatchID), any_value(InboundShipmentID),
           any_value(InboundShipmentLineNumber), any_value(BatchExpiryDate)
    from staging.stg_warehouse_snapshot
    group by WarehouseLotID) s
where not exists (select 1 from dwh.dim_lot d where d.WarehouseLotID = s.WarehouseLotID);

alter table dwh.fact_inventory_snapshot add column if not exists BatchWarehouseKey integer;

-- Reload every staged snapshot and drop rows that no source holds any more. Rows that only
-- the Phase 1 pipeline loads (data/incremental) are kept.
delete from dwh.fact_inventory_snapshot
where InventorySnapshotID in (select InventorySnapshotID from staging.stg_warehouse_snapshot)
   or InventorySnapshotID not in (select InventorySnapshotID from stg.inventory_snapshot);

insert into dwh.fact_inventory_snapshot
select
    w.InventorySnapshotID,
    coalesce(dd.DateKey, -1),
    coalesce(wh.WarehouseKey, -1),
    coalesce(lot.LotKey, -1),
    coalesce(point.MedicineKey, -1),
    w.InventoryStatus,
    w.OpeningQuantityPacks,
    w.ClosingQuantityPacks,
    w.AvailableQuantityPacks,
    w.ReservedQuantityPacks,
    w.QuarantineQuantityPacks,
    w.AllocatedBinCapacityPacks,
    w.ReceivedQuantityPacks,
    w.PutawayQuantityPacks,
    w.PickedQuantityPacks,
    w.ShippedQuantityPacks,
    w.TransferInQuantityPacks,
    w.TransferOutQuantityPacks,
    w.DamagedQuantityPacks,
    w.ExpiredQuantityPacks,
    w.AdjustmentQuantityPacks,
    case when w.StockoutFlag = 'Yes' then 1 else 0 end,
    case when w.NearExpiryFlag = 'Yes' then 1 else 0 end,
    datediff('day', w.SnapshotDate, w.BatchExpiryDate),
    coalesce(blw.BatchWarehouseKey, -1)
from staging.stg_warehouse_snapshot w
left join dwh.dim_date dd on dd.Date = w.SnapshotDate
left join dwh.dim_warehouse wh on wh.WarehouseID = w.WarehouseID
left join dwh.dim_batch_lot_warehouse blw
  on blw.ProductionBatchID = w.ProductionBatchID
 and blw.WarehouseLotID = w.WarehouseLotID
left join dwh.dim_lot lot on lot.WarehouseLotID = w.WarehouseLotID
left join dwh.dim_medicine point
  on point.MedicineID = w.MedicineID
 and w.SnapshotDate between point.EffectiveFromDate and point.EffectiveToDate;
