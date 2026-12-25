"""BI publishing and data engineering metrics (Airflow-free).

  publish_bi()          run every dashboard query on the DuckDB marts, time it (ops.query_log) and copy
                        the result to Postgres schema bi, the source of the Power BI report
  benchmark_queries()   repeat the dashboard queries to measure average response time
  snapshot_storage()    rows, size and date coverage of every ODS table, warehouse table and partition set
  record_pipeline()     duration of each pipeline stage against its SLA target
"""
from __future__ import annotations

import logging
import os
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
from psycopg2 import sql

from etl import config, ods

log = logging.getLogger(__name__)

EVENT_DATE_COLUMN = {
    "01_master_data": "EffectiveFromDate", "02_manufacturing_data": "OrderDate",
    "03_manufacturer_delivery_data": "DispatchDate", "04_warehouse_data": "SnapshotDate",
    "05_pharmacy_sales_data": "SalesDate", "06_hospital_demand_data": "DemandMonth",
    "07_iot_streaming_data": "EventTimestampUTC",
}
DOMAIN_LABEL = {
    "01_master_data": "Master data", "02_manufacturing_data": "Manufacturing",
    "03_manufacturer_delivery_data": "Manufacturer delivery", "04_warehouse_data": "Warehouse",
    "05_pharmacy_sales_data": "Pharmacy sales", "06_hospital_demand_data": "Hospital demand",
    "07_iot_streaming_data": "IoT telemetry",
}

# bi table -> (dashboard, widget, query on the DuckDB warehouse)
DATASETS = {
    "dim_medicine": ("Shared", "Medicine filter", """
        select MedicineID, GenericName, FictionalBrandName, DiseaseCategory, TherapeuticClass, ColdChainFlag,
               StorageMinTempC::double as StorageMinTempC, StorageMaxTempC::double as StorageMaxTempC,
               WholesalePriceUSD::double as WholesalePriceUSD, RecommendedRetailPriceUSD::double as RetailPriceUSD
        from dwh.dim_medicine where CurrentFlag = 'Yes' and MedicineKey <> -1"""),
    "dim_warehouse": ("Shared", "Warehouse filter", """
        select w.WarehouseID, w.WarehouseName, w.WarehouseTotalCapacityPacks as CapacityPacks,
               f.City, f.State, f.Region, f.Latitude, f.Longitude
        from dwh.dim_warehouse w left join dwh.dim_facility f on f.FacilityID = w.WarehouseID
        where w.WarehouseKey <> -1"""),
    "dim_carrier": ("Shared", "Carrier filter", """
        select VehicleID, CarrierID, CarrierName, TransportMode, RefrigeratedFlag
        from dwh.dim_vehicle where VehicleKey <> -1"""),
    "dim_date": ("Shared", "Date filter", """
        select Date, Year, Quarter, Month, MonthName, YearMonth, Season, date_trunc('month', Date)::date as MonthStart
        from dwh.dim_date where DateKey <> -1"""),
    "sales_monthly": ("Sales & Demand", "Revenue and margin by channel", """
        select date_trunc('month', Date)::date as MonthStart, MedicineID, ChannelGroup,
               count(*) as Transactions, sum(QuantitySoldPacks)::bigint as PacksSold,
               sum(NetSalesAmountUSD)::double as NetSalesUSD, sum(CostOfGoodsSoldUSD)::double as CostUSD,
               sum(GrossMarginUSD)::double as GrossMarginUSD, sum(ReturnedQuantityPacks)::bigint as ReturnedPacks
        from mart.v_sales where Date is not null group by all"""),
    "demand_monthly": ("Sales & Demand", "Hospital forecast vs consumption", """
        select strptime(YearMonth || '-01', '%Y-%m-%d')::date as MonthStart, MedicineID, HospitalName, HospitalType,
               ForecastPacks::bigint as ForecastPacks, ConsumedPacks::bigint as ConsumedPacks,
               DispensedPacks::bigint as DispensedPacks, UnfulfilledPacks::bigint as UnfulfilledPacks
        from mart.q2_demand_vs_sales"""),
    "stock_position": ("Inventory & Expiry", "Stockout vs overstock monitor", """
        select WarehouseID, MedicineID, ClosingQuantityPacks, AvgDailyOutflow::double as AvgDailyOutflow,
               DaysOfCover::double as DaysOfCover, InTransitPacks, Status, OpenLots, AsOfDate
        from mart.p2_stockout_overstock_monitor"""),
    "expiry_batch": ("Inventory & Expiry", "Near-expiry risk matrix", """
        select WarehouseID, MedicineID, ProductionBatchID, BatchExpiryDate, DaysRemainingShelfLife, ShelfLifeBucket,
               ClosingQuantityPacks, StockValueUSD::double as StockValueUSD,
               FinancialAtRiskUSD::double as FinancialAtRiskUSD
        from mart.p2_near_expiry_matrix"""),
    "fefo_compliance": ("Inventory & Expiry", "FEFO compliance by warehouse", """
        select WarehouseID, MedicineID, DispatchEventCount, ViolationCount, AllDispatchCount, WMSFlaggedCount
        from mart.p2_fefo_compliance"""),
    "stock_daily": ("Inventory & Expiry", "Stock on hand over time", """
        select SnapshotDate, WarehouseID, sum(ClosingQuantityPacks)::bigint as ClosingPacks,
               sum(ShippedQuantityPacks)::bigint as ShippedPacks
        from staging.stg_warehouse_snapshot group by all"""),
    "excursion_hourly": ("Traceability & Cold Chain", "Temperature and humidity heatmap", """
        select date_trunc('month', EventDate)::date as MonthStart, HourOfDay, LocationType, WarehouseID,
               StorageZoneID, StorageClass, VehicleID, count(*) as MonitoredHours,
               count(*) filter (where ExposureStatus like '%excursion%') as ExcursionHours,
               count(*) filter (where ExposureStatus like '%excursion%' and PacksAtRisk > 0) as ProductExcursionHours,
               count(*) filter (where TempExcursionMinutes > 0) as TempExcursionHours,
               count(*) filter (where HumidityExcursionMinutes > 0) as HumidityExcursionHours,
               round(sum(DegreeMinutes), 1) as DegreeMinutes, sum(DeviceAlertReadings)::bigint as LoggerAlerts,
               sum(ShockEvents)::bigint as ShockEvents, round(avg(AvgTempC), 2) as AvgTempC,
               max(MaxTempC) as MaxTempC, round(avg(AvgHumidityPct), 2) as AvgHumidityPct
        from mart.p3_thermal_exposure_hourly group by all"""),
    "excursion_event": ("Traceability & Cold Chain", "Excursion events by medicine", """
        select e.SensorReadingID, e.EventTs, e.EventDate, e.MedicineID, f.FacilityID as WarehouseID, e.StorageZoneID,
               e.StorageClass, e.TemperatureC, e.RelativeHumidityPct, e.AllowedMinTempC, e.AllowedMaxTempC,
               e.AllowedMaxHumidityPct, e.TempDeviationC, e.HumidityDeviationPct, e.ExposureMinutes,
               e.PacksExposed, e.Severity, e.LoggerAlerted
        from dwh.fact_p3_excursion_event e left join dwh.dim_facility f on f.FacilityKey = e.FacilityKey"""),
    "shipment_line": ("Traceability & Cold Chain", "Carrier OTIF and freight cost", """
        select ShipmentID, LineNo, SSCC18, ManufacturingOrderID, ProductionBatchID, WarehouseLotID, MedicineID,
               OriginPlant, DestinationWarehouseID as WarehouseID, VehicleID, DispatchDate, PromisedDeliveryDate,
               ArrivalDate, ShippedPacks, ReceivedPacks, DamagedPacks, ShortPacks, AllocatedMiles, PackMiles,
               TransitHours, DelayDays, OnTimeFlag, InFullFlag, OTIFFlag, FreightCostUSD::double as FreightCostUSD,
               DeliveryExceptionReason, LoggerReadings, MaxShockG, ShockEvents, SensorExcursionFlag, TraceStatus
        from mart.p3_shipment_traceability"""),
    "data_quality": ("Pipeline", "Latest data quality results", """
        select check_file, check_name, severity, failed_rows, status, checked_at from audit.dq_results
        qualify row_number() over (partition by check_file, check_name order by checked_at desc) = 1"""),
    "refresh_history": ("Pipeline", "Refresh history", """
        select 'Sales & Demand' as Mart, refresh_seq, refreshed_at_utc as RefreshedAtUTC, batch_mode as Mode,
               sales_rows + demand_rows + inventory_rows as FactRows, dq_passed, dq_total from audit.refresh_history
        union all
        select 'Inventory & Expiry', refresh_seq, run_ts, batch_mode,
               manufacturing_rows + delivery_rows + snapshot_rows, dq_passed, dq_total from audit.p2_refresh_history
        union all
        select 'Traceability & Cold Chain', refresh_seq, refreshed_at_utc, batch_mode,
               hourly_rows + excursion_events + shipment_lines, dq_passed, dq_total
        from audit.p3_refresh_history where batch_mode <> 'no-op'"""),
}
_PG_TYPES = {"VARCHAR": "text", "DATE": "date", "TIMESTAMP": "timestamp", "DOUBLE": "double precision",
             "INTEGER": "integer", "SMALLINT": "smallint", "BIGINT": "bigint", "BOOLEAN": "boolean"}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def initialize() -> None:
    ods.initialize()


def _warehouse() -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(config.DB_PATH), read_only=True)


def _log_query(run_id, purpose, dashboard, widget, executed_at, ms, rows, error=None) -> None:
    with ods.connect() as con, con, con.cursor() as cur:
        cur.execute("""insert into ops.query_log (run_id, executed_at, purpose, dashboard, widget, duration_ms,
                           rows_returned, status, error) values (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                    [run_id, executed_at, purpose, dashboard, widget, round(ms, 2), rows,
                     "failed" if error else "success", error])


def _timed(duck, run_id: str, purpose: str, name: str):
    """Run one dashboard query into a temporary table and log it, whatever its outcome."""
    dashboard, widget, query = DATASETS[name]
    executed_at, clock = _now(), time.perf_counter()
    try:
        duck.execute(f"create or replace temp table result as {query}")
        rows = duck.execute("select count(*) from result").fetchone()[0]
    except duckdb.Error as exc:
        _log_query(run_id, purpose, dashboard, widget, executed_at, (time.perf_counter() - clock) * 1000, 0, str(exc)[:500])
        raise
    _log_query(run_id, purpose, dashboard, widget, executed_at, (time.perf_counter() - clock) * 1000, rows)
    return rows


def publish_bi(run_id: str = "manual") -> dict:
    """Replace every bi table. Each table is swapped in one transaction, so a report never sees half of it."""
    initialize()
    published = {}
    duck = _warehouse()
    try:
        with tempfile.TemporaryDirectory(prefix="bi_publish_") as tmp:
            for name in DATASETS:
                rows = _timed(duck, run_id, "dashboard refresh", name)
                columns = duck.execute("describe result").fetchall()
                path = Path(tmp) / f"{name}.csv"
                duck.execute(f"copy result to '{path.as_posix()}' (format csv, header false, nullstr '\\N')")
                fields = []
                for column, dtype, *_ in columns:
                    if dtype not in _PG_TYPES:
                        raise TypeError(f"bi.{name}.{column}: unmapped type {dtype}")
                    fields.append(sql.SQL("{} {}").format(sql.Identifier(column.lower()), sql.SQL(_PG_TYPES[dtype])))
                with ods.connect() as con, con, con.cursor() as cur, path.open("r", encoding="utf-8") as stream:
                    target = sql.Identifier("bi", name)
                    cur.execute(sql.SQL("drop table if exists {}").format(target))
                    cur.execute(sql.SQL("create table {} ({})").format(target, sql.SQL(", ").join(fields)))
                    cur.copy_expert(sql.SQL("copy {} from stdin with (format csv, null '\\N')").format(target), stream)
                    if cur.rowcount != rows:
                        raise RuntimeError(f"bi.{name}: {cur.rowcount} of {rows} rows copied")
                published[name] = rows
    finally:
        duck.close()
    log.info("published %s", published)
    return published


def benchmark_queries(run_id: str = "manual", repeats: int = 3) -> int:
    duck = _warehouse()
    try:
        for _ in range(repeats):
            for name in DATASETS:
                _timed(duck, run_id, "benchmark", name)
    finally:
        duck.close()
    return repeats * len(DATASETS)


def snapshot_storage(run_id: str = "manual") -> int:
    measured, rows = _now(), []
    with ods.connect() as con, con.cursor() as cur:
        for stem, column in EVENT_DATE_COLUMN.items():
            table = sql.Identifier("ods", ods.table_name(stem))
            cur.execute("select to_regclass(%s)", [f"ods.{ods.table_name(stem)}"])
            if cur.fetchone()[0] is None:
                continue
            cur.execute(sql.SQL("""select count(*), min(left({c}, 10)), max(left({c}, 10)), count(distinct left({c}, 7))
                                   from {t}""").format(c=sql.Identifier(column), t=table))
            count, first, last, months = cur.fetchone()
            cur.execute("select pg_total_relation_size(%s)", [f"ods.{ods.table_name(stem)}"])
            rows.append(("Postgres staging (ODS)", DOMAIN_LABEL[stem], ods.table_name(stem), count,
                         cur.fetchone()[0] / 2**20, first, last, months))
    duck = _warehouse()
    try:
        for schema, table in duck.execute("""select table_schema, table_name from information_schema.tables
                where table_schema = 'dwh' and table_type = 'BASE TABLE' order by 2""").fetchall():
            count = duck.execute(f'select count(*) from "{schema}"."{table}"').fetchone()[0]
            kind = "Fact" if table.startswith("fact_") else "Dimension"
            rows.append(("DuckDB star schema", kind, table, count, None, None, None, None))
    finally:
        duck.close()
    rows.append(("DuckDB star schema", "Database file", config.DB_PATH.name, None,
                 os.path.getsize(config.DB_PATH) / 2**20, None, None, None))
    partitions = config.WAREHOUSE_DIR / "partitions"
    for folder in sorted(p for p in partitions.glob("*") if p.is_dir()) if partitions.exists() else []:
        days = [p.name.split("=", 1)[1] for p in folder.glob("SnapshotDate=*")]
        size = sum(os.path.getsize(f) for f in folder.rglob("*.parquet"))
        rows.append(("Parquet partitions", "Partitioned fact", folder.name, None, size / 2**20,
                     min(days, default=None), max(days, default=None), len({d[:7] for d in days})))
    with ods.connect() as con, con, con.cursor() as cur:
        cur.executemany("insert into ops.storage_snapshot values (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        [(run_id, measured, *r) for r in rows])
    return len(rows)


def record_pipeline(run_id: str, stages: list[dict]) -> None:
    """stages: dicts with stage, started_at, ended_at, sla_seconds and status."""
    with ods.connect() as con, con, con.cursor() as cur:
        cur.execute("delete from ops.pipeline_stage where run_id = %s", [run_id])
        for s in stages:
            seconds = (s["ended_at"] - s["started_at"]).total_seconds() if s["ended_at"] and s["started_at"] else None
            cur.execute("insert into ops.pipeline_stage values (%s,%s,%s,%s,%s,%s,%s,%s)",
                        [run_id, s["stage"], s["started_at"], s["ended_at"], seconds, s["sla_seconds"],
                         seconds is not None and seconds <= s["sla_seconds"], s["status"]])
