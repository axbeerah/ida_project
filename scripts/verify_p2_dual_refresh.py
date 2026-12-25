"""Execute and validate the Phase 2 baseline and incremental refreshes."""
import csv
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def _assert(condition, message):
    if not condition:
        raise AssertionError(message)


def _install_airflow_test_doubles():
    class Context:
        def __init__(self, *args, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc_value, traceback):
            return False

        def __rshift__(self, other):
            return other

    airflow = types.ModuleType("airflow")
    airflow.DAG = Context
    operators = types.ModuleType("airflow.operators")
    python_operator = types.ModuleType("airflow.operators.python")
    python_operator.PythonOperator = Context
    utils = types.ModuleType("airflow.utils")
    task_group = types.ModuleType("airflow.utils.task_group")
    task_group.TaskGroup = Context
    airflow.operators = operators
    airflow.utils = utils
    operators.python = python_operator
    utils.task_group = task_group
    sys.modules.update({
        "airflow": airflow,
        "airflow.operators": operators,
        "airflow.operators.python": python_operator,
        "airflow.utils": utils,
        "airflow.utils.task_group": task_group,
    })


def _load_dag():
    if importlib.util.find_spec("airflow") is None:
        _install_airflow_test_doubles()
    spec = importlib.util.spec_from_file_location(
        "phase2_inventory_dag", ROOT / "dags" / "pharma_inventory_expiry_mart.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _run_simulator(db_path, *args):
    env = os.environ.copy()
    env["PHARMA_P2_DB_PATH"] = str(db_path)
    result = subprocess.run(
        [sys.executable, "-m", "scripts.simulate_p2_refresh_batch", *args],
        cwd=str(ROOT), capture_output=True, text=True, env=env,
    )
    _assert(result.returncode == 0, f"Phase 2 simulator failed:\n{result.stdout}\n{result.stderr}")
    if result.stdout.strip():
        print(result.stdout.strip())


def _run_refresh(dag, run_id):
    dag._initialize_and_check_sources(run_id=run_id)
    dag._run_sql_file("01_staging_p2.sql", run_id=run_id)
    dag._run_sql_file("02_dq_p2.sql", run_id=run_id)
    dag._run_sql_file("03_dwh_p2.sql", run_id=run_id)
    dag._check_fact_keys(run_id=run_id)
    dag._clear_partitions(run_id=run_id)
    dag._run_sql_file("04_partition_p2.sql", run_id=run_id)
    dag._run_sql_file("05_mart_p2.sql", run_id=run_id)
    dag._run_sql_file("06_reconcile_p2.sql", run_id=run_id)
    dag._export_summaries(run_id=run_id)


def _partition_dates(dag):
    return {
        path.name.partition("=")[2]
        for path in dag.PARTITION_DIR.glob("SnapshotDate=*")
        if path.is_dir()
    }


def _partition_count(dag):
    return len(_partition_dates(dag))


def _use_temporary_warehouse(dag, temporary):
    import duckdb

    warehouse = temporary / "warehouse"
    warehouse.mkdir(parents=True)
    source_db = ROOT / "warehouse" / "pharma_sdi.duckdb"
    database = warehouse / "pharma_sdi.duckdb"
    shutil.copy2(source_db, database)
    with duckdb.connect(str(database)) as con:
        existing_tables = {
            (row[0], row[1])
            for row in con.execute("""
                select table_schema, table_name from information_schema.tables
                where table_schema = 'dwh'
            """).fetchall()
        }
        cleanup = {
            ("dwh", "fact_inventory_snapshot"): """
                delete from dwh.fact_inventory_snapshot
                where InventorySnapshotID like 'P2-INV-%'
            """,
            ("dwh", "fact_manufacturer_delivery"): """
                delete from dwh.fact_manufacturer_delivery
                where ShipmentID like 'P2-SHP-%' or ProductionBatchID like 'B26-P2-%'
            """,
            ("dwh", "fact_manufacturing"): """
                delete from dwh.fact_manufacturing
                where ManufacturingOrderID like 'MO-P2-%' or ProductionBatchID like 'B26-P2-%'
            """,
            ("dwh", "dim_batch_lot_warehouse"): """
                delete from dwh.dim_batch_lot_warehouse
                where ProductionBatchID like 'B26-P2-%'
                   or WarehouseLotID like 'P2-WHLOT-%'
            """,
        }
        for key, statement in cleanup.items():
            if key in existing_tables:
                con.execute(statement)
        for schema, table in [
            ("audit", "p2_refresh_history"),
        ]:
            exists = con.execute("""
                select count(*) from information_schema.tables
                where table_schema = ? and table_name = ?
            """, [schema, table]).fetchone()[0]
            if exists:
                con.execute(f"delete from {schema}.{table}")
        con.execute("""
            delete from audit.dq_results
            where check_file in ('02_dq_p2.sql', '04_partition_p2.sql', '06_reconcile_p2.sql')
        """)

    dag.WAREHOUSE_DIR = warehouse
    dag.DB_PATH = database
    dag.PARTITION_DIR = warehouse / "partitions" / "fact_inventory_snapshot"
    dag.EXPORT_DIR = temporary / "exports"
    dag.INVENTORY_DASHBOARD_DIR = temporary / "dashboard"
    dag.INVENTORY_DASHBOARD_DIR.mkdir(parents=True)
    shutil.copy2(
        ROOT / "dashboard" / "inventory_template.html",
        dag.INVENTORY_DASHBOARD_DIR / "inventory_template.html",
    )
    dag.RAW_DIR = ROOT / "data" / "raw"
    dag.INCREMENTAL_DIR = ROOT / "data" / "incremental_p2"


def _assert_dq_passed(dag, expected_mode):
    con = dag._connect()
    try:
        checks = con.execute("""
            select check_name, status
            from audit.dq_results
            where check_name between 'P2_DQ_01' and 'P2_DQ_11'
            qualify row_number() over (
                partition by check_name order by checked_at desc
            ) = 1
            order by check_name
        """).fetchall()
        history = con.execute("""
            select batch_mode, dq_passed, dq_total
            from audit.p2_refresh_history
            order by refresh_seq desc limit 1
        """).fetchone()
    finally:
        con.close()
    _assert(len(checks) == 11, f"Expected all eleven Phase 2 DQ gates; got {checks}")
    _assert(all(status == "PASS" for _, status in checks), f"Phase 2 DQ failures: {checks}")
    _assert(history and history[0] == expected_mode, f"Wrong refresh mode in audit: {history}")
    _assert(history[1] == history[2] == 11, f"Audit DQ count does not show 11/11: {history}")
    return checks


def _validate_dashboard(dag):
    data_path = dag.INVENTORY_DASHBOARD_DIR / "inventory_data.json"
    html_path = dag.INVENTORY_DASHBOARD_DIR / "inventory.html"
    _assert(data_path.is_file(), f"Missing generated JSON: {data_path}")
    _assert(html_path.is_file(), f"Missing generated HTML: {html_path}")
    data = json.loads(data_path.read_text(encoding="utf-8"))
    html = html_path.read_text(encoding="utf-8")
    _assert(data["batch_mode"] == "incremental", "Inventory dashboard JSON is not incremental")
    _assert(len(data["refresh_history"]) == 2, "Inventory dashboard omitted either refresh")
    _assert(data["dq_passed"] == data["dq_total"] == 11, "Dashboard DQ pill is not 11/11")
    _assert(data["partition_count"] > 0, "Dashboard reports no SnapshotDate partitions")
    _assert(data["top_at_risk_batches"], "Dashboard has no at-risk batch rows")
    _assert(data["fefo_by_warehouse"], "Dashboard has no warehouse FEFO metrics")
    _assert(data["fefo_violations"], "Dashboard has no FEFO violation pairs")
    _assert("inventory_data.json?t=" in html, "Dashboard has no live HTTP refresh request")
    _assert("/*__INVENTORY_DATA__*/" not in html, "Unreplaced dashboard data marker remains")
    _assert(not re.search(r"__[A-Z][A-Z0-9_]*__", html), "Unreplaced template placeholder remains")
    _assert("<!DOCTYPE html>" in html and "</html>" in html, "Generated inventory HTML is incomplete")

    validator = shutil.which("node")
    if validator:
        scripts = re.findall(r"<script(?:\s[^>]*)?>(.*?)</script>", html, re.S)
        _assert(scripts, "Generated dashboard contains no inline JavaScript")
        for index, script in enumerate(scripts):
            temporary = ROOT / "warehouse" / f"p2_dashboard_script_{index}.js"
            try:
                temporary.write_text(script, encoding="utf-8")
                result = subprocess.run(
                    [validator, "--check", str(temporary)],
                    capture_output=True, text=True,
                )
                _assert(result.returncode == 0,
                        f"Inventory JavaScript syntax failed:\n{result.stdout}\n{result.stderr}")
            finally:
                if temporary.exists():
                    temporary.unlink()
    return data


def main():
    dag = _load_dag()
    with tempfile.TemporaryDirectory(prefix="pharma_p2_verify_") as temp_dir:
        temporary = Path(temp_dir)
        _use_temporary_warehouse(dag, temporary)
        _run_simulator(dag.DB_PATH, "--reset", "--clear-history")
        _run_refresh(dag, "p2-refresh-1-baseline")
        baseline_checks = _assert_dq_passed(dag, "baseline")
        baseline_dates = _partition_dates(dag)
        _assert(baseline_dates, "Baseline produced no Parquet SnapshotDate partitions")
        con = dag._connect()
        try:
            baseline_history_count = con.execute(
                "select count(*) from audit.p2_refresh_history"
            ).fetchone()[0]
        finally:
            con.close()
        _assert(baseline_history_count == 1,
                f"Expected one baseline history row, got {baseline_history_count}")
        print(
            f"PASS: Refresh #1 baseline; DQ {len(baseline_checks)}/11; "
            f"partitions={len(baseline_dates)}."
        )

        _run_simulator(dag.DB_PATH, "--apply")
        incremental_path = ROOT / "data" / "incremental_p2" / "04_warehouse_data.csv"
        with incremental_path.open(encoding="utf-8", newline="") as stream:
            snapshot_dates = {row["SnapshotDate"] for row in csv.DictReader(stream)}
        _assert(len(snapshot_dates) == 1, f"Incremental batch has mixed snapshot dates: {snapshot_dates}")
        expected_date = next(iter(snapshot_dates))

        _run_refresh(dag, "p2-refresh-2-incremental")
        incremental_checks = _assert_dq_passed(dag, "incremental")
        incremental_dates = _partition_dates(dag)
        added_dates = incremental_dates - baseline_dates
        _assert(added_dates == {expected_date},
                f"Expected new SnapshotDate partition {expected_date}; added={sorted(added_dates)}")
        _assert(len(incremental_dates) == len(baseline_dates) + 1,
                f"Expected +1 SnapshotDate partition, baseline={len(baseline_dates)}, "
                f"incremental={len(incremental_dates)}")

        con = dag._connect()
        try:
            history = con.execute("""
                select refresh_seq, batch_mode, partition_count, at_risk_30_90_usd,
                       overall_fefo_pct, dq_passed, dq_total
                from audit.p2_refresh_history order by refresh_seq
            """).fetchall()
            duplicate_current_medicines = con.execute("""
                select count(*) from (
                    select MedicineID
                    from dwh.dim_medicine
                    where CurrentFlag = 'Yes' and MedicineKey <> -1
                    group by MedicineID having count(*) > 1
                )
            """).fetchone()[0]
            duplicate_stock_pairs = con.execute("""
                select count(*) from (
                    select WarehouseID, MedicineID
                    from mart.p2_stockout_overstock_monitor
                    group by WarehouseID, MedicineID having count(*) > 1
                )
            """).fetchone()[0]
            incremental_date_rows = con.execute("""
                select count(*), count(*) filter (where DateKey = -1)
                from dwh.fact_inventory_snapshot
                where DateKey = cast(strftime(try_cast(? as date), '%Y%m%d') as integer)
            """, [expected_date]).fetchone()
        finally:
            con.close()
        _assert(len(history) == 2, f"Expected two refresh history rows, got {history}")
        _assert([row[1] for row in history] == ["baseline", "incremental"],
                f"Refresh modes are incorrect: {history}")
        _assert(history[1][2] == history[0][2] + 1,
                f"Refresh history partition count did not increase by one: {history}")
        _assert(history[0][3] != history[1][3],
                f"FinancialAtRiskUSD did not update across refreshes: {history}")
        _assert(history[0][4] != history[1][4],
                f"FEFOCompliancePct did not update across refreshes: {history}")
        _assert(all(row[5] == row[6] == 11 for row in history),
                f"Refresh history does not show all DQ gates passing: {history}")
        _assert(duplicate_current_medicines == 0,
                f"Duplicate current MedicineID dimension records: {duplicate_current_medicines}")
        _assert(duplicate_stock_pairs == 0,
                f"Duplicate WarehouseID/MedicineID stock positions: {duplicate_stock_pairs}")
        _assert(incremental_date_rows[0] == 1260 and incremental_date_rows[1] == 0,
                f"Incremental snapshot facts are missing or have invalid dates: {incremental_date_rows}")

        data = _validate_dashboard(dag)
        print(
            f"PASS: Refresh #2 incremental; DQ {len(incremental_checks)}/11; "
            f"partitions={len(incremental_dates)} (+1, {expected_date}); "
            f"FinancialAtRiskUSD={history[1][3]} and FEFOCompliancePct={history[1][4]} updated."
        )
        print(
            f"PASS: two refresh-history rows, no duplicate current MedicineID or warehouse stock keys, "
            f"inventory_data.json ({len(data['top_at_risk_batches'])} at-risk batches), "
            "and compiled inventory.html."
        )


if __name__ == "__main__":
    main()
