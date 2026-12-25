"""End-to-end proof of the Data Oversampling Layer in a temporary warehouse.

Runs the Milestone 1 SDI pipeline and the Phase 2 inventory DAG code three times
(baseline -> + refresh_1 -> + refresh_2) against a throw-away DuckDB, landing the
oversampled batches from --input-dir one window at a time, and asserts that:
  * raw.* is appended, never truncated: each table grows by exactly the batch rows, and
    the baseline rows keep their original _loaded_at across both refreshes
  * the facts grow by exactly the batch rows (sales, demand, inventory, manufacturing,
    deliveries) and DimMedicine gains one SCD2 version per price revision
  * every error-severity M1 DQ check and all eleven Phase 2 DQ gates pass on every run
  * the facts reach the end of each refresh window
The live warehouse, exports and dashboards are never opened or written.

  python scripts/verify_oversampling_refresh.py [--input-dir data/oversampled]
"""
import argparse
import json
import shutil
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from etl import config, db  # noqa: E402
import oversample_pharma_data as osp  # noqa: E402
import verify_m2_dual_refresh as m1_verify  # noqa: E402
import verify_p2_dual_refresh as p2_verify  # noqa: E402

FACTS = {
    "05_pharmacy_sales_data": "dwh.fact_pharmacy_sales",
    "06_hospital_demand_data": "dwh.fact_hospital_demand",
    "04_warehouse_data": "dwh.fact_inventory_snapshot",
    "02_manufacturing_data": "dwh.fact_manufacturing",
    "03_manufacturer_delivery_data": "dwh.fact_manufacturer_delivery",
}


def _assert(condition, message):
    if not condition:
        raise AssertionError(message)


def _snapshot(con, step, m1_results):
    scalar = lambda sql, p=None: con.execute(sql, p or []).fetchone()[0]  # noqa: E731
    raw = {stem: scalar(f"select count(*) from {table}") for stem, (table, _) in config.SOURCES.items()}
    baseline_load = {stem: [str(v) for v in con.execute(
        f"select count(*), min(_loaded_at), max(_loaded_at) from {table} where _source_file = ?",
        [config.source_path(stem).name]).fetchone()] for stem, (table, _) in config.SOURCES.items()}
    facts = {stem: scalar(f"select count(*) from {table}") for stem, table in FACTS.items()}
    facts["01_master_data"] = scalar("select count(*) from dwh.dim_medicine where MedicineKey <> -1")
    p2 = con.execute("""
        select check_name, status from audit.dq_results where check_name between 'P2_DQ_01' and 'P2_DQ_11'
        qualify row_number() over (partition by check_name order by checked_at desc) = 1""").fetchall()
    return {
        "step": step,
        "raw_rows": raw,
        "baseline_rows_loaded_at": baseline_load,
        "fact_rows": facts,
        "manifest_files": scalar("select count(*) from audit.raw_ingest_manifest"),
        "max_sales_date": str(scalar("select max(d.Date) from dwh.fact_pharmacy_sales f "
                                     "join dwh.dim_date d using (DateKey)")),
        "max_snapshot_date": str(scalar("select max(d.Date) from dwh.fact_inventory_snapshot f "
                                        "join dwh.dim_date d using (DateKey)")),
        "max_demand_month": str(scalar("select max(d.Date) from dwh.fact_hospital_demand f "
                                       "join dwh.dim_date d using (DateKey)")),
        "m1_dq_checks": len(m1_results),
        "m1_dq_errors_failed": sum(r["severity"] == "error" and r["failed_rows"] > 0 for r in m1_results),
        "m1_dq_warnings": sum(r["severity"] != "error" and r["failed_rows"] > 0 for r in m1_results),
        "p2_dq_passed": sum(s == "PASS" for _, s in p2),
        "p2_dq_total": len(p2),
        "refresh_history_rows": scalar("select count(*) from audit.refresh_history"),
        "p2_refresh_history_rows": scalar("select count(*) from audit.p2_refresh_history"),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--input-dir", type=Path, default=config.OVERSAMPLE_DIR,
                        help="Directory holding the refresh_1 and refresh_2 batches and manifests.")
    parser.add_argument("--json-out", type=Path, help="Result file (default <input-dir>/pipeline_verification.json).")
    args = parser.parse_args()
    source = args.input_dir.resolve()
    manifests = {}
    for label in osp.LABELS[:2]:
        path = osp.manifest_path(source, label)
        _assert(path.exists(), f"Missing {path}; generate {label} first.")
        manifests[label] = json.loads(path.read_text(encoding="utf-8"))

    p2 = p2_verify._load_dag()
    snapshots = []
    with tempfile.TemporaryDirectory(prefix="pharma_oversample_verify_") as tmp:
        temp = Path(tmp)
        landing = temp / "landing"
        for path in (landing, temp / "no_deltas", temp / "dashboard", temp / "p2_dashboard"):
            path.mkdir(parents=True)
        config.WAREHOUSE_DIR = temp / "warehouse"
        config.DB_PATH = config.WAREHOUSE_DIR / "pharma_sdi.duckdb"
        config.EXPORT_DIR = temp / "exports"
        config.DASHBOARD_DIR = temp / "dashboard"
        config.INCREMENTAL_DIR = temp / "no_deltas"
        config.OVERSAMPLE_DIR = landing
        shutil.copy2(ROOT / "dashboard" / "template.html", config.DASHBOARD_DIR / "template.html")
        p2.WAREHOUSE_DIR, p2.DB_PATH = config.WAREHOUSE_DIR, config.DB_PATH
        p2.PARTITION_DIR = config.WAREHOUSE_DIR / "partitions" / "fact_inventory_snapshot"
        p2.EXPORT_DIR = temp / "p2_exports"
        p2.INVENTORY_DASHBOARD_DIR = temp / "p2_dashboard"
        p2.INCREMENTAL_DIR = temp / "no_deltas"
        p2.OVERSAMPLE_DIR = landing
        shutil.copy2(ROOT / "dashboard" / "inventory_template.html", p2.INVENTORY_DASHBOARD_DIR)

        for step in ("baseline", *osp.LABELS[:2]):
            if step != "baseline":
                for entry in manifests[step]["files"].values():
                    shutil.copy2(source / entry["file"], landing / entry["file"])
            run_id = f"oversampling-{step}"
            print(f"--- {step}: M1 SDI pipeline", flush=True)
            m1_results = m1_verify._pipeline(run_id)
            print(f"--- {step}: Phase 2 inventory pipeline", flush=True)
            p2_verify._run_refresh(p2, run_id)
            con = db.connect()
            try:
                snapshots.append(_snapshot(con, step, m1_results))
            finally:
                con.close()

    # ---- assertions
    for prev, cur in zip(snapshots, snapshots[1:]):
        m = manifests[cur["step"]]
        batch = {stem: entry["rows"] for stem, entry in m["files"].items()}
        for stem in config.SOURCES:
            _assert(cur["raw_rows"][stem] == prev["raw_rows"][stem] + batch[stem],
                    f"{cur['step']}: raw {stem} did not grow by exactly the batch rows")
            _assert(cur["baseline_rows_loaded_at"][stem] == prev["baseline_rows_loaded_at"][stem],
                    f"{cur['step']}: baseline rows of {stem} were reloaded (raw table truncated)")
        for stem in (*FACTS, "01_master_data"):
            _assert(cur["fact_rows"][stem] == prev["fact_rows"][stem] + batch[stem],
                    f"{cur['step']}: {FACTS.get(stem, 'dwh.dim_medicine')} grew by "
                    f"{cur['fact_rows'][stem] - prev['fact_rows'][stem]}, expected {batch[stem]}")
        _assert(cur["max_sales_date"] == cur["max_snapshot_date"] == m["window_end"],
                f"{cur['step']}: facts end at {cur['max_sales_date']}/{cur['max_snapshot_date']}, "
                f"window ends {m['window_end']}")
        _assert(cur["max_demand_month"][:7] == m["window_end"][:7], f"{cur['step']}: demand does not reach the window")
    for snap in snapshots:
        _assert(snap["m1_dq_errors_failed"] == 0, f"{snap['step']}: M1 error-severity DQ checks failed")
        _assert(snap["p2_dq_passed"] == snap["p2_dq_total"] == 11, f"{snap['step']}: Phase 2 DQ not 11/11")
    _assert([s["refresh_history_rows"] for s in snapshots] == [1, 2, 3], "M1 refresh history is not 1, 2, 3 rows")

    result = {
        "verified_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "input_dir": str(source),
        "windows": {label: [m["window_start"], m["window_end"]] for label, m in manifests.items()},
        "snapshots": snapshots,
        "verdict": "PASS",
    }
    out = args.json_out or source / "pipeline_verification.json"
    out.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(f"\n{'step':<11}{'raw sales':>11}{'fact sales':>12}{'fact inventory':>16}{'fact demand':>13}"
          f"{'mfg orders':>12}{'deliveries':>12}{'M1 DQ err':>11}{'P2 DQ':>7}")
    for s in snapshots:
        f = s["fact_rows"]
        print(f"{s['step']:<11}{s['raw_rows']['05_pharmacy_sales_data']:>11,}{f['05_pharmacy_sales_data']:>12,}"
              f"{f['04_warehouse_data']:>16,}{f['06_hospital_demand_data']:>13,}{f['02_manufacturing_data']:>12,}"
              f"{f['03_manufacturer_delivery_data']:>12,}{s['m1_dq_errors_failed']:>11}"
              f"{s['p2_dq_passed']:>4}/{s['p2_dq_total']}")
    print(f"PASS: raw.* appended (baseline _loaded_at unchanged), facts grew by exactly each batch, "
          f"DQ clean on all 3 runs. Wrote {out}")


if __name__ == "__main__":
    main()
