"""Milestone 3 (project Phase 2) - Inventory, expiry and replenishment data mart."""
import csv
import json
import logging
import shutil
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

import duckdb  # noqa: E402

from etl import db  # noqa: E402

RAW_DIR = PROJECT_ROOT / "data" / "raw"
INCREMENTAL_DIR = PROJECT_ROOT / "data" / "incremental_p2"
OVERSAMPLE_DIR = PROJECT_ROOT / "data" / "oversampled"   # scripts/oversample_pharma_data.py
SQL_DIR = PROJECT_ROOT / "sql" / "phase2_inventory"
WAREHOUSE_DIR = PROJECT_ROOT / "warehouse"
DB_PATH = WAREHOUSE_DIR / "pharma_sdi.duckdb"
PARTITION_DIR = WAREHOUSE_DIR / "partitions" / "fact_inventory_snapshot"
EXPORT_DIR = PROJECT_ROOT / "exports"
SOURCE_STEMS = (
    "02_manufacturing_data",
    "03_manufacturer_delivery_data",
    "04_warehouse_data",
)
SOURCE_FILE_KEYS = {
    "02_manufacturing_data": "p2_manufacturing_files",
    "03_manufacturer_delivery_data": "p2_delivery_files",
    "04_warehouse_data": "p2_warehouse_files",
}
P2_MARTS = (
    "p2_stockout_overstock_monitor",
    "p2_near_expiry_matrix",
    "p2_fefo_compliance",
)
# Bump when a KPI definition changes; the dashboard only compares refreshes of the same version.
METRIC_VERSION = 2
DQ_FILES = ("02_dq_p2.sql", "04_partition_p2.sql", "06_reconcile_p2.sql")
HISTORY_COLUMNS_V2 = {
    "at_risk_1_90_usd": "decimal(18,2)",
    "as_of_date": "date",
    "closing_packs": "bigint",
    "stockout_positions": "integer",
    "critical_low_positions": "integer",
    "overstock_positions": "integer",
    "in_transit_lines": "integer",
    "in_transit_packs": "bigint",
    "fefo_events": "bigint",
    "fefo_violations": "bigint",
    "metric_version": "integer",
}
INVENTORY_DASHBOARD_DIR = PROJECT_ROOT / "dashboard"
log = logging.getLogger(__name__)


def _connect():
    WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(DB_PATH))


def _run_sql_file(filename, **ctx):
    sql_path = SQL_DIR / filename
    sql = sql_path.read_text(encoding="utf-8")
    sql = sql.replace("{{project_root}}", PROJECT_ROOT.as_posix().replace("'", "''"))
    sql = sql.replace("{{partition_dir}}", PARTITION_DIR.as_posix().replace("'", "''"))
    for stem, key in SOURCE_FILE_KEYS.items():
        sources = [
            path for path in (RAW_DIR / f"{stem}.csv", RAW_DIR / f"{stem}.csv.gz")
            if path.exists()
        ]
        sources.extend(sorted(INCREMENTAL_DIR.glob(f"{stem}*.csv")))
        sources.extend(sorted(INCREMENTAL_DIR.glob(f"{stem}*.csv.gz")))
        sources.extend(sorted(OVERSAMPLE_DIR.glob(f"{stem}__refresh_*.csv.gz")))
        if not sources:
            raise FileNotFoundError(f"No source files found for Phase 2 input {stem}")
        source_list = "[" + ", ".join(
            "'" + path.as_posix().replace("'", "''") + "'" for path in sources
        ) + "]"
        sql = sql.replace("{{" + key + "}}", source_list)
    con = _connect()
    try:
        for statement in db._split(sql):
            con.execute(statement)
    finally:
        con.close()
    log.info("Ran %s for %s", sql_path, ctx.get("run_id", "manual"))


def _initialize_and_check_sources(**ctx):
    setup_path = PROJECT_ROOT / "sql" / "00_setup" / "00_create_schemas.sql"
    con = _connect()
    try:
        for statement in db._split(setup_path.read_text(encoding="utf-8")):
            con.execute(statement)
        missing = [
            stem for stem in SOURCE_STEMS
            if not (RAW_DIR / (stem + ".csv")).exists()
            and not (RAW_DIR / (stem + ".csv.gz")).exists()
        ]
        if missing:
            raise FileNotFoundError(f"Missing Phase 2 source files: {missing}")
        prerequisites = {
            (row[0], row[1])
            for row in con.execute("""
                select table_schema, table_name
                from information_schema.tables
                where (table_schema, table_name) in (
                    ('dwh', 'dim_medicine'),
                    ('dwh', 'dim_warehouse'),
                    ('dwh', 'fact_inventory_snapshot')
                )
            """).fetchall()
        }
        expected = {
            ("dwh", "dim_medicine"),
            ("dwh", "dim_warehouse"),
            ("dwh", "fact_inventory_snapshot"),
        }
        if prerequisites != expected:
            raise RuntimeError(
                "Run the Milestone 1 warehouse first; Phase 2 requires "
                "dwh.dim_medicine, dwh.dim_warehouse, and "
                "dwh.fact_inventory_snapshot."
            )
    finally:
        con.close()


def _clear_partitions(**ctx):
    shutil.rmtree(PARTITION_DIR, ignore_errors=True)
    PARTITION_DIR.parent.mkdir(parents=True, exist_ok=True)
    log.info("Cleared partition output directory %s", PARTITION_DIR)


def _check_fact_keys(**ctx):
    con = _connect()
    try:
        failed_rows = con.execute("""
            select count(*)
            from dwh.fact_inventory_snapshot
            where DateKey = -1 or MedicineKey = -1 or LotKey = -1
        """).fetchone()[0]
        con.execute("""
            insert into audit.dq_results
            values (?, ?, ?, ?, ?, ?, ?)
        """, [
            ctx["run_id"], "02_dq_p2.sql", "P2_DQ_06", "blocking", failed_rows,
            "PASS" if failed_rows == 0 else "FAIL",
            datetime.now(timezone.utc).replace(tzinfo=None),
        ])
    finally:
        con.close()
    if failed_rows:
        raise ValueError(f"P2_DQ_06 failed: {failed_rows} inventory facts have unknown keys")


def _create_refresh_history(con):
    con.execute("""
        create table if not exists audit.p2_refresh_history (
            refresh_seq integer,
            run_ts timestamp,
            batch_mode varchar,
            manufacturing_rows bigint,
            delivery_rows bigint,
            snapshot_rows bigint,
            partition_count integer,
            at_risk_30_90_usd decimal(18,2),
            overall_fefo_pct decimal(8,2),
            dq_passed integer,
            dq_total integer
        )
    """)
    for name, sql_type in HISTORY_COLUMNS_V2.items():
        con.execute(f"alter table audit.p2_refresh_history add column if not exists {name} {sql_type}")


def _is_incremental(con):
    """True when staging holds more rows than the baseline extracts (templates are header-only)."""
    tables = {
        "02_manufacturing_data": "staging.stg_manufacturing",
        "03_manufacturer_delivery_data": "staging.stg_manufacturer_delivery",
        "04_warehouse_data": "staging.stg_warehouse_snapshot",
    }
    for stem, table in tables.items():
        path = next(p for p in (RAW_DIR / f"{stem}.csv", RAW_DIR / f"{stem}.csv.gz") if p.exists())
        baseline = con.execute(
            "select count(*) from read_csv(?, header=true, all_varchar=true)", [path.as_posix()]
        ).fetchone()[0]
        if con.execute(f"select count(*) from {table}").fetchone()[0] > baseline:
            return True
    return False


def _json_default(value):
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime,)):
        return value.isoformat()
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def _query_rows(con, query):
    cursor = con.execute(query)
    columns = [column[0] for column in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def _export_summaries(**ctx):
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    partition_count = sum(path.is_dir() for path in PARTITION_DIR.glob("SnapshotDate=*"))
    con = _connect()
    try:
        _create_refresh_history(con)
        batch_mode = "incremental" if _is_incremental(con) else "baseline"
        counts = con.execute("""
            select
                (select count(*) from dwh.fact_manufacturing),
                (select count(*) from dwh.fact_manufacturer_delivery),
                (select count(*) from dwh.fact_inventory_snapshot)
        """).fetchone()
        risk = con.execute("""
            select
                coalesce(sum(FinancialAtRiskUSD) filter (where DaysRemainingShelfLife between 31 and 90), 0),
                coalesce(sum(FinancialAtRiskUSD), 0)
            from mart.p2_near_expiry_matrix
        """).fetchone()
        stock = con.execute("""
            select max(AsOfDate), sum(ClosingQuantityPacks)::bigint,
                   count(*) filter (where Status = 'Stockout'),
                   count(*) filter (where Status = 'Critical Low'),
                   count(*) filter (where Status = 'Overstock')
            from mart.p2_stockout_overstock_monitor
        """).fetchone()
        # counted from staging: a line can be on its way to a warehouse that never stocked the medicine
        transit = con.execute("""
            select count(*), coalesce(sum(ShippedPacks), 0)::bigint
            from staging.stg_manufacturer_delivery
            where DispatchDate <= ? and (ArrivalDate is null or ArrivalDate > ?)
        """, [stock[0], stock[0]]).fetchone()
        fefo = con.execute("""
            select coalesce(sum(DispatchEventCount), 0)::bigint, coalesce(sum(ViolationCount), 0)::bigint,
                   sum(AllDispatchCount)::bigint, sum(WMSFlaggedCount)::bigint
            from mart.p2_fefo_compliance
        """).fetchone()
        fefo_pct = round(100.0 * (1 - fefo[1] / fefo[0]), 2) if fefo[0] else None
        dq = con.execute("""
            select
                count(*) filter (where status = 'PASS'),
                count(*)
            from (
                select status
                from audit.dq_results
                where check_file in (?, ?, ?)
                qualify row_number() over (
                    partition by check_file, check_name order by checked_at desc
                ) = 1
            ) latest
        """, list(DQ_FILES)).fetchone()
        refresh_seq = con.execute(
            "select coalesce(max(refresh_seq), 0) + 1 from audit.p2_refresh_history"
        ).fetchone()[0]
        run_ts = datetime.now(timezone.utc).replace(tzinfo=None)
        history_row = {
            "refresh_seq": refresh_seq, "run_ts": run_ts, "batch_mode": batch_mode,
            "manufacturing_rows": counts[0], "delivery_rows": counts[1], "snapshot_rows": counts[2],
            "partition_count": partition_count, "at_risk_30_90_usd": risk[0],
            "overall_fefo_pct": fefo_pct, "dq_passed": dq[0], "dq_total": dq[1],
            "at_risk_1_90_usd": risk[1], "as_of_date": stock[0], "closing_packs": stock[1],
            "stockout_positions": stock[2], "critical_low_positions": stock[3],
            "overstock_positions": stock[4], "in_transit_lines": transit[0],
            "in_transit_packs": transit[1], "fefo_events": fefo[0], "fefo_violations": fefo[1],
            "metric_version": METRIC_VERSION,
        }
        con.execute(
            f"insert into audit.p2_refresh_history ({', '.join(history_row)}) "
            f"values ({', '.join('?' * len(history_row))})", list(history_row.values()))

        for view_name in P2_MARTS:
            output = EXPORT_DIR / f"{view_name}.csv"
            rows = con.execute(f"select * from mart.{view_name}").fetchall()
            headers = [column[0] for column in con.description]
            with output.open("w", encoding="utf-8", newline="") as stream:
                writer = csv.writer(stream, lineterminator="\n")
                writer.writerow(headers)
                writer.writerows(rows)

        risk_rows = _query_rows(con, """
            select
                e.WarehouseID,
                coalesce(wh.WarehouseName, e.WarehouseID) as WarehouseName,
                e.MedicineID,
                coalesce(m.GenericName, e.MedicineID) as GenericName,
                coalesce(m.TherapeuticClass, 'Unknown') as TherapeuticClass,
                e.ProductionBatchID,
                e.BatchExpiryDate,
                e.DaysRemainingShelfLife as DaysRemaining,
                e.ClosingQuantityPacks as PacksAtRisk,
                e.FinancialAtRiskUSD,
                case when e.DaysRemainingShelfLife <= 30 then '1-30d'
                     when e.DaysRemainingShelfLife <= 60 then '31-60d'
                     else '61-90d' end as Bucket
            from mart.p2_near_expiry_matrix e
            left join dwh.dim_warehouse wh on wh.WarehouseID = e.WarehouseID
            left join dwh.dim_medicine m
              on m.MedicineID = e.MedicineID and m.CurrentFlag = 'Yes'
            where e.DaysRemainingShelfLife between 1 and 90
        """)
        risk_by_warehouse_bucket = _query_rows(con, """
            select
                e.WarehouseID,
                coalesce(wh.WarehouseName, e.WarehouseID) as WarehouseName,
                case when e.DaysRemainingShelfLife <= 30 then '1-30d'
                     when e.DaysRemainingShelfLife <= 60 then '31-60d'
                     else '61-90d' end as Bucket,
                sum(e.ClosingQuantityPacks)::bigint as PacksAtRisk,
                sum(e.FinancialAtRiskUSD) as FinancialAtRiskUSD
            from mart.p2_near_expiry_matrix e
            left join dwh.dim_warehouse wh on wh.WarehouseID = e.WarehouseID
            where e.DaysRemainingShelfLife between 1 and 90
            group by all
            order by WarehouseName, Bucket
        """)
        stockout_overstock = _query_rows(con, """
            select
                s.WarehouseID,
                coalesce(w.WarehouseName, s.WarehouseID) as WarehouseName,
                s.MedicineID,
                coalesce(m.GenericName, s.MedicineID) as GenericName,
                coalesce(m.TherapeuticClass, 'Unknown') as TherapeuticClass,
                s.ClosingQuantityPacks,
                s.DaysOfCover,
                s.InTransitPacks,
                s.Status
            from mart.p2_stockout_overstock_monitor s
            left join dwh.dim_warehouse w on w.WarehouseID = s.WarehouseID
            left join dwh.dim_medicine m
              on m.MedicineID = s.MedicineID and m.CurrentFlag = 'Yes'
            order by WarehouseName, m.TherapeuticClass, s.MedicineID
        """)
        fefo_by_warehouse = _query_rows(con, """
            select
                f.WarehouseID,
                coalesce(w.WarehouseName, f.WarehouseID) as WarehouseName,
                sum(f.DispatchEventCount)::bigint as DispatchEventCount,
                sum(f.ViolationCount)::bigint as ViolationCount,
                case when sum(f.DispatchEventCount) = 0 then null
                     else 100.0 * (1.0 - sum(f.ViolationCount)::double
                                       / sum(f.DispatchEventCount))
                end as FEFOCompliancePct
            from mart.p2_fefo_compliance f
            left join dwh.dim_warehouse w on w.WarehouseID = f.WarehouseID
            group by f.WarehouseID, w.WarehouseName
            order by FEFOCompliancePct desc nulls last, WarehouseName
        """)
        fefo_violations = _query_rows(con, """
            select
                p.SnapshotDate,
                p.WarehouseID,
                coalesce(w.WarehouseName, p.WarehouseID) as WarehouseName,
                p.MedicineID,
                coalesce(m.GenericName, p.MedicineID) as GenericName,
                p.EarlierExpiryBatchID,
                p.EarlierExpiryDate,
                p.DispatchedBatchID,
                p.DispatchedExpiryDate,
                p.ShippedQuantityPacks
            from mart.p2_fefo_event p
            left join dwh.dim_warehouse w on w.WarehouseID = p.WarehouseID
            left join dwh.dim_medicine m
              on m.MedicineID = p.MedicineID and m.CurrentFlag = 'Yes'
            where p.ViolationFlag = 1
            order by p.SnapshotDate desc, p.WarehouseID, p.MedicineID, p.DispatchedBatchID
            limit 30
        """)
        refresh_history = _query_rows(con, """
            select * from audit.p2_refresh_history order by refresh_seq
        """)
        dashboard_data = {
            "generated_at": datetime.now(timezone.utc),
            "batch_mode": batch_mode,
            "dq_passed": dq[0],
            "dq_total": dq[1],
            "partition_count": partition_count,
            "as_of_date": stock[0],
            "in_transit": {"lines": transit[0], "packs": transit[1]},
            "fefo_basis": {"multi_batch_dispatches": fefo[0], "violations": fefo[1],
                           "all_dispatches": fefo[2], "wms_flagged": fefo[3]},
            "stockout_overstock": stockout_overstock,
            "risk_by_warehouse_bucket": risk_by_warehouse_bucket,
            "top_at_risk_batches": sorted(
                risk_rows, key=lambda row: row["FinancialAtRiskUSD"], reverse=True
            )[:25],
            "fefo_by_warehouse": fefo_by_warehouse,
            "fefo_violations": fefo_violations,
            "refresh_history": refresh_history,
        }
    finally:
        con.close()

    INVENTORY_DASHBOARD_DIR.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(dashboard_data, default=_json_default, separators=(",", ":"))
    (INVENTORY_DASHBOARD_DIR / "inventory_data.json").write_text(payload, encoding="utf-8")
    template = (INVENTORY_DASHBOARD_DIR / "inventory_template.html").read_text(encoding="utf-8")
    marker = "/*__INVENTORY_DATA__*/null"
    if marker not in template:
        raise ValueError(f"Inventory dashboard template is missing its data marker: {marker}")
    html = template.replace(marker, payload.replace("</", "<\\/"))
    (INVENTORY_DASHBOARD_DIR / "inventory.html").write_text(html, encoding="utf-8")


default_args = {
    "owner": "inventory-expiry-mart",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="pharma_inventory_expiry_mart",
    description="Milestone 3 inventory expiry and supply-chain mart",
    start_date=datetime(2025, 1, 1),
    schedule=None,  # started by pharma_master_pipeline (one DuckDB writer at a time)
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args=default_args,
    tags=["milestone-3", "inventory", "duckdb"],
) as dag:
    with TaskGroup("extract_raw", tooltip="Initialize and validate Phase 2 source files") as extract:
        initialize = PythonOperator(
            task_id="initialize_and_check_sources",
            python_callable=_initialize_and_check_sources,
        )

    with TaskGroup("staging_dq", tooltip="Type and deduplicate Phase 2 source data") as staging:
        stage = PythonOperator(
            task_id="stage_inventory_sources",
            python_callable=_run_sql_file,
            op_args=["01_staging_p2.sql"],
        )
        staging_checks = PythonOperator(
            task_id="run_staging_data_quality_checks",
            python_callable=_run_sql_file,
            op_args=["02_dq_p2.sql"],
        )
        stage >> staging_checks

    with TaskGroup("dimensions", tooltip="Build Phase 2 dimensions and supply facts") as dimensions:
        build = PythonOperator(
            task_id="build_phase2_dimensions_and_facts",
            python_callable=_run_sql_file,
            op_args=["03_dwh_p2.sql"],
        )
        fact_dq = PythonOperator(
            task_id="check_inventory_fact_keys",
            python_callable=_check_fact_keys,
        )
        build >> fact_dq

    with TaskGroup("facts_partition", tooltip="Clear and export inventory snapshot partitions") as facts:
        clear = PythonOperator(task_id="clear_snapshot_partitions", python_callable=_clear_partitions)
        partition = PythonOperator(
            task_id="partition_inventory_snapshot",
            python_callable=_run_sql_file,
            op_args=["04_partition_p2.sql"],
        )
        clear >> partition

    with TaskGroup("mart_export", tooltip="Build Phase 2 marts and append refresh history") as mart:
        views = PythonOperator(
            task_id="create_phase2_mart_views",
            python_callable=_run_sql_file,
            op_args=["05_mart_p2.sql"],
        )
        reconcile = PythonOperator(
            task_id="reconcile_facts_and_marts",
            python_callable=_run_sql_file,
            op_args=["06_reconcile_p2.sql"],
        )
        export = PythonOperator(task_id="export_summaries_and_refresh_history", python_callable=_export_summaries)
        views >> reconcile >> export

    extract >> staging >> dimensions >> facts >> mart
