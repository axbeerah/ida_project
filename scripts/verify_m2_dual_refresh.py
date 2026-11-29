"""Run baseline and incremental pipeline checks in an isolated temporary warehouse."""
import csv
import importlib.util
import json
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from etl import config, db, export  # noqa: E402
import simulate_refresh_batch  # noqa: E402


def _assert(condition, message):
    if not condition:
        raise AssertionError(message)


def _pipeline(run_id):
    db.run_sql_file("00_setup/00_create_schemas.sql", run_id=run_id)
    for stem in config.SOURCES:
        db.load_raw_file(stem, run_id=run_id)
    for sql_file in [
        "02_staging/stg_medicine.sql",
        "02_staging/stg_supply.sql",
        "02_staging/stg_sales_demand.sql",
    ]:
        db.run_sql_file(sql_file, run_id=run_id)
    dq_staging = db.run_checks("06_quality/dq_staging.sql", run_id=run_id)
    for sql_file in [
        "03_dimensions/dim_date.sql",
        "03_dimensions/dim_location.sql",
        "03_dimensions/dim_medicine.sql",
        "03_dimensions/dim_supply.sql",
        "03_dimensions/dim_customer.sql",
        "03_dimensions/dim_junk.sql",
        "04_facts/fact_pharmacy_sales.sql",
        "04_facts/fact_hospital_demand.sql",
        "04_facts/fact_inventory_snapshot.sql",
    ]:
        db.run_sql_file(sql_file, run_id=run_id)
    dq_warehouse = db.run_checks("06_quality/dq_warehouse.sql", run_id=run_id)
    db.run_sql_file("05_query_layer/query_layer_views.sql", run_id=run_id)
    db.run_sql_file(
        "07_oversampling/bootstrap_confidence.sql",
        run_id=run_id,
        params={"replicates": 20, "seed": 0.42},
    )
    export.export_query_layer(run_id=run_id)
    return dq_staging + dq_warehouse


def _scalar(con, sql, params=None):
    return con.execute(sql, params or []).fetchone()[0]


def _fact_counts(con):
    return {
        "sales": _scalar(con, "select count(*) from dwh.fact_pharmacy_sales"),
        "demand": _scalar(con, "select count(*) from dwh.fact_hospital_demand"),
        "inventory": _scalar(con, "select count(*) from dwh.fact_inventory_snapshot"),
        "medicine": _scalar(con, "select count(*) from dwh.dim_medicine where MedicineKey <> -1"),
    }


def _assert_error_checks_pass(results, phase):
    failures = [r for r in results if r["severity"] == "error" and r["failed_rows"] > 0]
    _assert(not failures, f"{phase} has error-severity DQ failures: {failures}")
    new_names = [
        "MedicineID is non-null",
        "InternalSKU", "UnitRetailPriceUSD", "UnitManufacturingCostUSD",
        "WholesalePriceUSD", "RecommendedRetailPriceUSD", "SalesDate within",
        "DemandMonth within", "SnapshotDate within",
    ]
    for name in new_names:
        matches = [r for r in results if name in r["check"]]
        _assert(matches and all(r["failed_rows"] == 0 for r in matches),
                f"{phase} did not pass new DQ gate {name}")


def _validate_javascript(index_path):
    html = index_path.read_text(encoding="utf-8")
    scripts = [script for script in re.findall(r"<script(?:\s[^>]*)?>(.*?)</script>", html, re.S) if script.strip()]
    _assert(scripts, "Generated dashboard contains no inline JavaScript")
    if importlib.util.find_spec("esprima"):
        import esprima

        for script in scripts:
            esprima.parseScript(script)
        return "esprima"
    node = shutil.which("node")
    if node:
        with tempfile.TemporaryDirectory() as temp_dir:
            for i, script in enumerate(scripts):
                path = Path(temp_dir) / f"script_{i}.js"
                path.write_text(script, encoding="utf-8")
                subprocess.run([node, "--check", str(path)], check=True, capture_output=True, text=True)
        return "node --check"
    return "unavailable"


def main():
    original = {
        "warehouse": config.WAREHOUSE_DIR,
        "db": config.DB_PATH,
        "export": config.EXPORT_DIR,
        "dashboard": config.DASHBOARD_DIR,
        "incremental": config.INCREMENTAL_DIR,
    }
    with tempfile.TemporaryDirectory(prefix="pharma_m2_verify_") as temporary:
        temp = Path(temporary)
        config.WAREHOUSE_DIR = temp / "warehouse"
        config.DB_PATH = config.WAREHOUSE_DIR / "pharma_sdi.duckdb"
        config.EXPORT_DIR = temp / "exports"
        config.DASHBOARD_DIR = temp / "dashboard"
        config.INCREMENTAL_DIR = temp / "data" / "incremental"
        config.DASHBOARD_DIR.mkdir(parents=True)
        shutil.copy2(ROOT / "dashboard" / "template.html", config.DASHBOARD_DIR / "template.html")

        baseline_results = _pipeline("m2-refresh-1-baseline")
        _assert_error_checks_pass(baseline_results, "Baseline")
        con = db.connect()
        try:
            baseline_counts = _fact_counts(con)
        finally:
            con.close()
        _assert(baseline_counts["medicine"] == 63, f"Expected 63 baseline SCD2 rows: {baseline_counts}")
        con = db.connect()
        try:
            cold_rows = con.execute("""
                select q.MedicineID, q.VelocityRankDesc, q.VelocityRankAsc, m.ColdChainFlag, q.MovementTier
                from mart.q4_cold_chain_velocity q
                join dwh.dim_medicine m on m.MedicineID = q.MedicineID and m.CurrentFlag = 'Yes'
            """).fetchall()
            _assert(cold_rows, "Q4 returned no cold-chain medicines")
            _assert(all(r[3] == "Yes" and r[1] > 0 and r[2] > 0 for r in cold_rows),
                    f"Q4 contains invalid medicine attributes/ranks: {cold_rows[:3]}")
            _assert(any(r[4] == "Fast-Moving" for r in cold_rows)
                    and any(r[4] == "Slow-Moving" for r in cold_rows),
                    f"Q4 did not classify both velocity tails: {cold_rows}")
            _assert(_scalar(con, "select count(*) from audit.refresh_history") == 1,
                    "Baseline refresh history row is missing")
        finally:
            con.close()

        # A repeated export for the same Airflow run must update its existing
        # history record, not allocate a new refresh sequence.
        export.export_query_layer(run_id="m2-refresh-1-baseline")
        con = db.connect()
        try:
            _assert(_scalar(con, "select count(*) from audit.refresh_history") == 1,
                    "Re-export duplicated the baseline refresh history")
        finally:
            con.close()

        simulate_refresh_batch._apply()
        delta_counts = {}
        for stem, filename in simulate_refresh_batch.BATCH_FILES.items():
            path = config.INCREMENTAL_DIR / filename
            with path.open(encoding="utf-8", newline="") as stream:
                delta_counts[stem] = sum(1 for _ in csv.DictReader(stream))
        _assert(delta_counts["05_pharmacy_sales_data"] == 2500, f"Unexpected delta sales size: {delta_counts}")
        _assert(delta_counts["06_hospital_demand_data"] == 756, f"Unexpected delta demand size: {delta_counts}")
        _assert(delta_counts["04_warehouse_data"] > 0, f"Missing inventory delta: {delta_counts}")
        with (config.INCREMENTAL_DIR / simulate_refresh_batch.BATCH_FILES["06_hospital_demand_data"]).open(
            encoding="utf-8", newline=""
        ) as stream:
            unmet_records = sum(int(row["UnfulfilledDemandPacks"]) > 0 for row in csv.DictReader(stream))
        _assert(0 < unmet_records < 150, f"Expected a small number of unmet-demand records, got {unmet_records}")

        incremental_results = _pipeline("m2-refresh-2-incremental")
        _assert_error_checks_pass(incremental_results, "Incremental")
        _assert(
            all(r["failed_rows"] == 0 for r in incremental_results
                if any(term in r["check"] for term in [
                    "InternalSKU", "UnitRetailPriceUSD", "UnitManufacturingCostUSD",
                    "WholesalePriceUSD", "RecommendedRetailPriceUSD", "SalesDate within",
                    "DemandMonth within", "SnapshotDate within",
                ])),
            "One or more new mandatory DQ checks reported failed rows",
        )
        con = db.connect()
        try:
            second_counts = _fact_counts(con)
        finally:
            con.close()
        expected = {
            "sales": delta_counts["05_pharmacy_sales_data"],
            "demand": delta_counts["06_hospital_demand_data"],
            "inventory": delta_counts["04_warehouse_data"],
            "medicine": 1,
        }
        actual_delta = {key: second_counts[key] - baseline_counts[key] for key in expected}
        _assert(actual_delta == expected, f"Fact/dimension row deltas differ: expected {expected}, got {actual_delta}")

        con = db.connect()
        try:
            _assert(_scalar(con, "select count(*) from dwh.dim_date where Date = date '2026-01-31'") == 1,
                    "DimDate did not extend through the 2026 delta dates")
            _assert(_scalar(con, """
                select count(*) from dwh.dim_medicine
                where CurrentFlag = 'Yes' and ColdChainFlag = 'Yes' and EffectiveFromDate = date '2026-01-01'
                  and MedicineID = (select MedicineID from raw.master_data
                                    where EffectiveFromDate = '2026-01-01' limit 1)
            """) == 1, "The price change did not create an active cold-chain SCD2 version")
            _assert(_scalar(con, "select count(*) from audit.refresh_history") == 2,
                    "Expected exactly two refresh history rows")
            history = con.execute("""
                select run_id, batch_mode, dq_passed, dq_total
                from audit.refresh_history order by refresh_seq
            """).fetchall()
            _assert([r[1] for r in history] == ["baseline", "incremental"], f"Wrong batch modes: {history}")
            _assert(history[0][2] == history[0][3] and history[1][2] == history[1][3],
                    f"Refresh history DQ totals do not pass: {history}")
            for table, id_column, prefix in [
                ("fact_pharmacy_sales", "SalesTransactionID", "M2SALE-"),
                ("fact_hospital_demand", "HospitalDemandRecordID", "M2HDEM-"),
                ("fact_inventory_snapshot", "InventorySnapshotID", "M2INV-"),
            ]:
                bad = _scalar(con, f"""
                    select count(*) from dwh.{table} where {id_column} like ?
                    and -1 in ({'DateKey, MedicineKey, PharmacyKey, ChannelKey, WarehouseKey, LotKey, BatchKey' if table == 'fact_pharmacy_sales' else 'DateKey, HospitalKey, MedicineKey, DemandStatusKey' if table == 'fact_hospital_demand' else 'DateKey, WarehouseKey, LotKey, MedicineKey'})
                """, [prefix + "%"])
                _assert(bad == 0, f"Delta rows in {table} use Unknown surrogate keys: {bad}")
            _assert(_scalar(con, "select count(*) from mart.q4_cold_chain_velocity") > 0,
                    "Q4 view is empty after incremental refresh")
        finally:
            con.close()

        data_path = config.DASHBOARD_DIR / "data.json"
        html_path = config.DASHBOARD_DIR / "index.html"
        data = json.loads(data_path.read_text(encoding="utf-8"))
        _assert(data["run_id"] == "m2-refresh-2-incremental", "dashboard data does not show refresh #2")
        _assert(data["batch_mode"] == "incremental", "dashboard data has the wrong batch mode")
        _assert(len(data["refresh_history"]) == 2, "dashboard data omitted refresh history")
        previous_refresh, current_refresh = data["refresh_history"]
        _assert(current_refresh["delta_sales_rows"] == 2500, "refresh history sales delta is incorrect")
        _assert(current_refresh["delta_demand_rows"] == 756, "refresh history demand delta is incorrect")
        _assert(current_refresh["delta_inventory_rows"] == delta_counts["04_warehouse_data"],
                "refresh history inventory delta is incorrect")
        _assert(current_refresh["delta_medicine_scd2_rows"] == 1, "refresh history SCD2 delta is incorrect")
        _assert(current_refresh["delta_net_sales_usd"] != 0, "refresh history sales KPI delta is zero")
        _assert(all(current_refresh[key] != 0 for key in [
            "delta_sales_rows", "delta_demand_rows", "delta_inventory_rows",
            "delta_medicine_scd2_rows", "delta_net_sales_usd",
        ]), "One or more refresh-history deltas are zero")
        _assert("q4_cold_chain_velocity" in data and data["q4_cold_chain_velocity"],
                "dashboard data omitted Q4 medicines")
        html = html_path.read_text(encoding="utf-8")
        _assert('"run_id":"m2-refresh-2-incremental"' in html, "Offline HTML fallback is stale")
        js_validator = _validate_javascript(html_path)

        test = subprocess.run(
            [sys.executable, str(ROOT / "tests" / "test_scd2_dim_medicine.py")],
            cwd=str(ROOT), capture_output=True, text=True,
        )
        _assert(test.returncode == 0, f"SCD2 regression test failed:\n{test.stdout}\n{test.stderr}")

        model_script = ROOT / "scripts" / "m1_walkthrough.py"
        model_result = "not present in this checkout"
        if model_script.exists():
            result = subprocess.run(
                [sys.executable, str(model_script), "--only", "model"],
                cwd=str(ROOT), capture_output=True, text=True,
            )
            _assert(result.returncode == 0, f"Milestone 1 model walkthrough failed:\n{result.stdout}\n{result.stderr}")
            model_result = "passed"

        (ROOT / "exports").mkdir(exist_ok=True)
        shutil.copy2(config.EXPORT_DIR / "q4_cold_chain_velocity.csv",
                     ROOT / "exports" / "q4_cold_chain_velocity.csv")
        shutil.copy2(data_path, ROOT / "dashboard" / "data.json")
        shutil.copy2(html_path, ROOT / "dashboard" / "index.html")

        print(f"PASS: Refresh #1 rows: sales={baseline_counts['sales']}, demand={baseline_counts['demand']}, "
              f"inventory={baseline_counts['inventory']}, SCD2 medicine={baseline_counts['medicine']}; "
              f"net sales=${previous_refresh['total_net_sales_usd']:,.2f}")
        print(f"PASS: Refresh #2 deltas: sales={actual_delta['sales']}, demand={actual_delta['demand']}, "
              f"inventory={actual_delta['inventory']}, SCD2 medicine={actual_delta['medicine']}; "
              f"net sales delta=${current_refresh['delta_net_sales_usd']:,.2f}")
        print(f"PASS: Refresh #2 totals: sales={second_counts['sales']}, demand={second_counts['demand']}, "
              f"inventory={second_counts['inventory']}, SCD2 medicine={second_counts['medicine']}; "
              f"net sales=${current_refresh['total_net_sales_usd']:,.2f}; "
              f"unmet demand={current_refresh['total_unmet_packs']:,} packs")
        print(f"PASS: mandatory DQ checks: {len(incremental_results)} total, "
              f"{sum(r['status'] == 'PASS' for r in incremental_results)} passed, "
              f"{sum(r['failed_rows'] > 0 for r in incremental_results)} checks with failed rows")
        print("PASS: refresh history, idempotent export, Q4 rankings, 2026 dates, and dashboard data/index.")
        print(f"SCD2 regression test: {test.stdout.strip()}")
        print(f"Milestone 1 model walkthrough: {model_result}")
        print(f"Inline JavaScript syntax validation: {js_validator}")
        print("Published the verified dashboard snapshot and Q4 CSV; the live warehouse was untouched.")
        if js_validator == "unavailable":
            print("NOTE: install esprima or Node.js to run the optional JavaScript parser check.")
        if model_result != "passed":
            print("NOTE: scripts/m1_walkthrough.py is not present, so its requested model-only command could not run.")

    simulate_refresh_batch._reset(clear_history=False)
    for key, value in original.items():
        if key == "warehouse":
            config.WAREHOUSE_DIR = value
        elif key == "db":
            config.DB_PATH = value
        elif key == "export":
            config.EXPORT_DIR = value
        elif key == "dashboard":
            config.DASHBOARD_DIR = value
        else:
            config.INCREMENTAL_DIR = value


if __name__ == "__main__":
    main()
