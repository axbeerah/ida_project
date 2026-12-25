"""Phase 3 - End-to-End Traceability & Cold Chain Performance mart (micro-batch).

Task callables for dags/pharma_traceability_coldchain_mart.py. They import nothing from
Airflow, so the same pipeline runs from the command line:

    python -m etl.p3_traceability [--full-rebuild]

Micro-batch contract (idempotent):
  1. ingest   append any new landing file of sources 03/04/07 to raw.* (etl/db.py manifest)
  2. plan     diff audit.raw_ingest_manifest against audit.p3_processed_files: every event
              date touched by a new, rewritten or retracted file (or missing on disk) becomes a
              pending partition. Nothing new -> an empty plan and a cheap no-op run.
  3. build    delete + insert the pending EventDate partitions of the hourly exposure and
              excursion facts, then rewrite exactly those SnapshotDate=YYYY-MM-DD parquet
              directories. Rerunning a failed batch rebuilds the same dates to the same rows.
  4. dq       blocking checks; the watermark is committed only after they pass.
  5. commit   record the batch's files in audit.p3_processed_files + audit.p3_refresh_history.
"""
from __future__ import annotations

import argparse
import csv
import logging
import shutil
import sys
from datetime import date, datetime, timezone
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from etl import config, db  # noqa: E402

log = logging.getLogger(__name__)

SQL_SUBDIR = "phase3_traceability"
SOURCE_STEMS = ("03_manufacturer_delivery_data", "04_warehouse_data", "07_iot_streaming_data")
PARTITION_ROOT = config.WAREHOUSE_DIR / "partitions"
PARTITION_CHUNK_DAYS = 31
PARTITIONED_FACTS = {
    "p3_thermal_exposure_hourly": "dwh.fact_p3_thermal_exposure_hourly",
    "p3_excursion_event": "dwh.fact_p3_excursion_event",
}
P3_MARTS = (
    "p3_excursion_summary",
    "p3_excursion_heatmap",
    "p3_thermal_exposure_log",
    "p3_range_validation_medicine",
    "p3_carrier_otif",
    "p3_shipment_traceability",
)
# event dates each raw source contributes, per landing file
_FILE_DATES = {
    "raw.iot_streaming_data": """
        select distinct try_strptime(EventTimestampUTC, '%Y-%m-%dT%H:%M:%SZ')::date as d
        from raw.iot_streaming_data where _source_file = ?""",
    "raw.warehouse_data": """
        select distinct try_cast(SnapshotDate as date) as d
        from raw.warehouse_data where _source_file = ?""",
    # a shipment line changes what is exposed on every day it is in transit
    "raw.manufacturer_delivery_data": """
        select distinct unnest(generate_series(
                   try_cast(DispatchDate as date),
                   greatest(try_cast(ActualDeliveryDate as date), try_cast(PromisedDeliveryDate as date)),
                   interval 1 day))::date as d
        from raw.manufacturer_delivery_data
        where _source_file = ? and try_cast(DispatchDate as date) is not null""",
}


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _sql(name: str) -> str:
    text = (config.SQL_DIR / SQL_SUBDIR / name).read_text(encoding="utf-8")
    return text.replace("{{partition_dir}}", PARTITION_ROOT.as_posix().replace("'", "''"))


def _run_sql(con, name: str) -> None:
    for statement in db._split(_sql(name)):
        con.execute(statement)
    log.info("ran %s/%s", SQL_SUBDIR, name)


# ---------------------------------------------------------------- tasks
def initialize(run_id: str = "manual") -> None:
    """Schemas, macros and Phase 3 objects; fails fast if the SDI warehouse is missing."""
    con = db.connect()
    try:
        for statement in db._split((config.SQL_DIR / "00_setup" / "00_create_schemas.sql").read_text()):
            con.execute(statement)
        found = {r[0] for r in con.execute("""
            select table_schema || '.' || table_name from information_schema.tables
            where table_schema || '.' || table_name in ('dwh.dim_medicine', 'dwh.dim_date')""").fetchall()}
        missing = {"dwh.dim_medicine", "dwh.dim_date"} - found
        if missing:
            raise RuntimeError(f"Run pharma_sdi_data_mart first: Phase 3 needs the conformed {sorted(missing)}")
        _run_sql(con, "00_setup_p3.sql")
    finally:
        con.close()


def ingest(run_id: str = "manual") -> dict:
    """Append new landing files of the three Phase 3 sources (no-op for files already seen)."""
    return {stem: db.load_raw_file(stem, run_id) for stem in SOURCE_STEMS}


def stage(run_id: str = "manual") -> None:
    con = db.connect()
    try:
        _run_sql(con, "01_staging_p3.sql")
    finally:
        con.close()


def build_dimensions(run_id: str = "manual") -> None:
    con = db.connect()
    try:
        _run_sql(con, "02_dims_p3.sql")
        counts = con.execute("""select (select count(*) from dwh.dim_facility), (select count(*) from dwh.dim_vehicle),
                                       (select count(*) from dwh.dim_device)""").fetchone()
        log.info("Dim_Facility %s, Dim_Vehicle %s, Dim_Device %s rows", *counts)
    finally:
        con.close()


def _partition_dates_on_disk(table: str) -> set[date]:
    root = PARTITION_ROOT / table
    return {date.fromisoformat(p.name.split("=", 1)[1]) for p in root.glob("SnapshotDate=*") if p.is_dir()}


def plan_microbatch(run_id: str = "manual", full_rebuild: bool = False) -> dict:
    """Write the batch plan to audit.p3_pending_files / audit.p3_pending_dates."""
    con = db.connect()
    try:
        tables = [config.SOURCES[s][0] for s in SOURCE_STEMS]
        marks = ",".join("?" * len(tables))
        manifest = {(t, f): sha for t, f, sha in con.execute(
            f"select table_name, source_file, file_sha256 from audit.raw_ingest_manifest where table_name in ({marks})",
            tables).fetchall()}
        processed = {(t, f): (sha, d0, d1) for t, f, sha, d0, d1 in con.execute(
            "select table_name, source_file, file_sha256, min_date, max_date from audit.p3_processed_files").fetchall()}
        fact_dates = {r[0] for r in con.execute(
            "select distinct EventDate from dwh.fact_p3_thermal_exposure_hourly").fetchall()}
        mode = "full" if (full_rebuild or not fact_dates) else "micro-batch"
        seen = {} if mode == "full" else processed

        pending: set[date] = set()
        file_rows = []
        for (table, name), sha in sorted(manifest.items()):
            if seen.get((table, name), (None,))[0] == sha:
                continue
            dates = {r[0] for r in con.execute(_FILE_DATES[table], [name]).fetchall() if r[0] is not None}
            pending |= dates
            file_rows.append((table, name, sha, min(dates, default=None), max(dates, default=None), run_id))
        for (table, name), (sha, d0, d1) in sorted(processed.items()):
            if manifest.get((table, name)) == sha:
                continue
            # retracted or rewritten: everything it contributed must be recomputed
            if d0 is not None:
                pending |= {d for d in fact_dates if d0 <= d <= d1}
            if (table, name) not in manifest:
                file_rows.append((table, name, None, d0, d1, run_id))
        if mode == "full":
            pending |= fact_dates
        # self-heal: a loaded date whose parquet directory went missing is rewritten
        for part, table in PARTITIONED_FACTS.items():
            loaded = {r[0] for r in con.execute(f"select distinct EventDate from {table}").fetchall()}
            pending |= loaded - _partition_dates_on_disk(part)

        con.execute("begin")
        con.execute("delete from audit.p3_pending_files")
        con.execute("delete from audit.p3_pending_dates")
        if file_rows:
            con.executemany("insert into audit.p3_pending_files values (?, ?, ?, ?, ?, ?)", file_rows)
        if pending:
            con.executemany("insert into audit.p3_pending_dates values (?, ?, ?)",
                            [(d, run_id, mode) for d in sorted(pending)])
        con.execute("commit")
    finally:
        con.close()
    plan = {"mode": mode if (pending or file_rows) else "no-op", "files": len(file_rows), "dates": len(pending),
            "first": str(min(pending)) if pending else None, "last": str(max(pending)) if pending else None}
    log.info("micro-batch plan: %s", plan)
    return plan


def build_partitions(run_id: str = "manual") -> dict:
    """Rebuild the pending EventDate partitions in DuckDB and on disk (delete + insert)."""
    con = db.connect()
    try:
        pending = [r[0] for r in con.execute(
            "select distinct PendingDate from audit.p3_pending_dates order by 1").fetchall()]
        full = con.execute("select count(*) from audit.p3_pending_dates where reason = 'full'").fetchone()[0] > 0
        files = con.execute("select count(*) from audit.p3_pending_files").fetchone()[0]
        if not pending and not files:
            log.info("nothing new: no partition rebuilt")
            return {"partitions": 0, "hourly_rows": 0, "readings": 0}
        _run_sql(con, "03_facts_p3.sql")
        for part, table in PARTITIONED_FACTS.items():
            root = PARTITION_ROOT / part
            if full:
                shutil.rmtree(root, ignore_errors=True)
            for d in pending:
                shutil.rmtree(root / f"SnapshotDate={d.isoformat()}", ignore_errors=True)
            root.mkdir(parents=True, exist_ok=True)
            target = root.as_posix().replace("'", "''")
            # one COPY per chunk of days: a partitioned write keeps a writer open per partition,
            # so bounding the fan-out keeps memory flat inside the ~3.8 GiB Docker VM
            for i in range(0, len(pending), PARTITION_CHUNK_DAYS):
                chunk = pending[i:i + PARTITION_CHUNK_DAYS]
                con.execute(f"""
                    copy (select *, EventDate as SnapshotDate from {table}
                          where EventDate between ? and ?
                            and EventDate in (select PendingDate from audit.p3_pending_dates))
                    to '{target}' (format parquet, partition_by (SnapshotDate), overwrite_or_ignore true)""",
                            [chunk[0], chunk[-1]])
        rebuilt = con.execute("""
            select count(*), coalesce(sum(ReadingCount), 0) from dwh.fact_p3_thermal_exposure_hourly
            where EventDate in (select PendingDate from audit.p3_pending_dates)""").fetchone()
    finally:
        con.close()
    result = {"partitions": len(pending), "hourly_rows": rebuilt[0], "readings": rebuilt[1]}
    log.info("rebuilt %s", result)
    return result


def run_dq(run_id: str = "manual") -> list[dict]:
    con = db.connect()
    results = []
    try:
        for statement in db._split(_sql("04_dq_p3.sql")):
            name, severity, failed = con.execute(statement).fetchone()
            status = "PASS" if failed == 0 else ("FAIL" if severity == "error" else "WARN")
            con.execute("insert into audit.dq_results values (?, ?, ?, ?, ?, ?, ?)",
                        [run_id, "04_dq_p3.sql", name, severity, failed, status, _now()])
            results.append({"check": name, "severity": severity, "failed_rows": failed, "status": status})
            log.info("[%s] %-70s failed_rows=%s", status, name, failed)
    finally:
        con.close()
    failures = [r for r in results if r["status"] == "FAIL"]
    if failures:
        raise ValueError(f"Phase 3 data quality errors: {failures}")
    return results


def build_marts(run_id: str = "manual") -> None:
    con = db.connect()
    try:
        _run_sql(con, "05_mart_p3.sql")
    finally:
        con.close()


def commit_and_export(run_id: str = "manual") -> dict:
    """Commit the watermark, append refresh history and export the mart views as CSV."""
    config.EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    con = db.connect()
    try:
        con.execute("begin")
        plan = con.execute("""select count(*), coalesce(max(reason), 'no-op') from audit.p3_pending_dates""").fetchone()
        readings = con.execute("""
            select coalesce(sum(ReadingCount), 0) from dwh.fact_p3_thermal_exposure_hourly
            where EventDate in (select PendingDate from audit.p3_pending_dates)""").fetchone()[0]
        con.execute("""
            delete from audit.p3_processed_files p using audit.p3_pending_files f
            where p.table_name = f.table_name and p.source_file = f.source_file""")
        if plan[1] == "full":
            con.execute("delete from audit.p3_processed_files")
        con.execute("""
            insert into audit.p3_processed_files
            select table_name, source_file, file_sha256, min_date, max_date, run_id, ? from audit.p3_pending_files
            where file_sha256 is not null""", [_now()])
        con.execute("delete from audit.p3_pending_files")
        con.execute("delete from audit.p3_pending_dates")
        dq = con.execute("""
            select count(*) filter (where status <> 'FAIL'), count(*) from audit.dq_results
            where run_id = ? and check_file = '04_dq_p3.sql'""", [run_id]).fetchone()
        totals = con.execute("""
            select (select count(*) from dwh.fact_p3_thermal_exposure_hourly),
                   (select count(*) from dwh.fact_p3_excursion_event),
                   (select count(*) from dwh.fact_p3_shipment_trace)""").fetchone()
        seq = con.execute("select coalesce(max(refresh_seq), 0) + 1 from audit.p3_refresh_history").fetchone()[0]
        mode = plan[1] if plan[0] else "no-op"
        con.execute("delete from audit.p3_refresh_history where run_id = ?", [run_id])
        con.execute("insert into audit.p3_refresh_history values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [seq, run_id, _now(), mode, plan[0], readings, *totals, dq[0], dq[1]])
        con.execute("commit")
        for view in P3_MARTS:  # the exported views are aggregates or filtered logs: < 1 s in total
            cur = con.execute(f"select * from mart.{view}")
            with (config.EXPORT_DIR / f"{view}.csv").open("w", encoding="utf-8", newline="") as stream:
                writer = csv.writer(stream, lineterminator="\n")
                writer.writerow([c[0] for c in cur.description])
                while rows := cur.fetchmany(50_000):
                    writer.writerows(rows)
    finally:
        con.close()
    summary = {"refresh_seq": seq, "mode": mode, "partitions": plan[0], "readings": readings,
               "hourly_rows": totals[0], "excursion_events": totals[1], "shipment_lines": totals[2],
               "dq": f"{dq[0]}/{dq[1]}"}
    log.info("committed %s", summary)
    return summary


def run_all(full_rebuild: bool = False) -> dict:
    run_id = "p3-" + db.new_run_id()
    initialize(run_id)
    ingest(run_id)
    stage(run_id)
    build_dimensions(run_id)
    plan = plan_microbatch(run_id, full_rebuild=full_rebuild)
    build_partitions(run_id)
    run_dq(run_id)
    build_marts(run_id)
    summary = commit_and_export(run_id)
    return {"run_id": run_id, "plan": plan, **summary}


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--full-rebuild", action="store_true", help="recompute every EventDate partition")
    print(run_all(parser.parse_args().full_rebuild))
