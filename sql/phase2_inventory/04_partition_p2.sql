copy (
    select
        f.InventorySnapshotID,
        coalesce(w.SnapshotDate, dd.Date) as SnapshotDate,
        coalesce(w.WarehouseID, wh.WarehouseID) as WarehouseID,
        coalesce(w.MedicineID, wm.MedicineID) as MedicineID,
        w.ProductionBatchID,
        w.WarehouseLotID,
        f.DateKey,
        f.WarehouseKey,
        f.LotKey,
        f.BatchWarehouseKey,
        f.MedicineKey,
        f.InventoryStatus,
        f.OpeningQuantityPacks,
        f.ClosingQuantityPacks,
        f.AvailableQuantityPacks,
        f.ReservedQuantityPacks,
        f.QuarantineQuantityPacks,
        f.AllocatedBinCapacityPacks,
        f.ReceivedQuantityPacks,
        f.PutawayQuantityPacks,
        f.PickedQuantityPacks,
        f.ShippedQuantityPacks,
        f.TransferInQuantityPacks,
        f.TransferOutQuantityPacks,
        f.DamagedQuantityPacks,
        f.ExpiredQuantityPacks,
        f.AdjustmentQuantityPacks,
        f.StockoutFlag,
        f.NearExpiryFlag,
        f.DaysToExpiry
    from dwh.fact_inventory_snapshot f
    left join staging.stg_warehouse_snapshot w
      on w.InventorySnapshotID = f.InventorySnapshotID
    left join dwh.dim_date dd on dd.DateKey = f.DateKey
    left join dwh.dim_warehouse wh on wh.WarehouseKey = f.WarehouseKey
    left join dwh.dim_medicine wm
      on wm.MedicineKey = f.MedicineKey
) to '{{partition_dir}}'
(format parquet, partition_by (SnapshotDate), overwrite_or_ignore 1);

insert into audit.dq_results
select 'p2_partition',
       '04_partition_p2.sql',
       'P2_DQ_07',
       'blocking',
       abs(
           (select count(*) from dwh.fact_inventory_snapshot)
           -
           (select count(*) from read_parquet(
               '{{partition_dir}}/SnapshotDate=*/*.parquet',
               hive_partitioning=false
           ))
       ),
       case
           when (select count(*) from dwh.fact_inventory_snapshot)
              = (select count(*) from read_parquet(
                    '{{partition_dir}}/SnapshotDate=*/*.parquet',
                    hive_partitioning=false
                ))
           then 'PASS' else 'FAIL'
       end,
       current_timestamp;
