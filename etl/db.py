"""Small runner around DuckDB used by every Airflow task.

- run_sql_file: executes one .sql file (statements separated by ';') and logs row counts
- load_raw_file: appends each new landing file into the raw schema as text (no type guessing,
  keeps leading zeros); raw.* is the append-only historical store, never truncated
- run_checks: runs a data-quality SQL file and fails the task if an 'error' check fails
"""
import hashlib
import json
import logging
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from etl import config

log = logging.getLogger(__name__)

_MANIFEST_DDL = """
create table if not exists audit.raw_ingest_manifest (
    table_name varchar, source_file varchar, file_sha256 varchar, row_count bigint,
    run_id varchar, ingested_at timestamp)
"""


def connect() -> duckdb.DuckDBPyConnection:
    config.WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(config.DB_PATH))


def _split(sql: str) -> list[str]:
    # strip line comments, then split on ';' at line ends (our SQL files never use ';' inside strings)
    sql = re.sub(r"--[^\n]*", "", sql)
    return [s.strip() for s in re.split(r";\s*\n|;\s*$", sql) if s.strip()]


def _log_load(con, run_id: str, table: str) -> int:
    n = con.execute(f"select count(*) from {table}").fetchone()[0]
    con.execute(
        "insert into audit.load_log values (?, ?, ?, ?)",
        [run_id, table, n, datetime.now(timezone.utc).replace(tzinfo=None)],
    )
    log.info("%s -> %s rows", table, f"{n:,}")
    return n


def run_sql_file(rel_path: str, run_id: str = "manual", params: dict | None = None,
                 log_tables: list[str] | None = None) -> dict:
    path = config.SQL_DIR / rel_path
    sql = path.read_text()
    for k, v in (params or {}).items():
        sql = sql.replace("{{" + k + "}}", str(v))
    con = connect()
    try:
        for stmt in _split(sql):
            con.execute(stmt)
        counts = {t: _log_load(con, run_id, t) for t in (log_tables or [])}
    finally:
        con.close()
    log.info("ran %s", rel_path)
    return counts


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _select_file(path: Path) -> str:
    path_sql = path.as_posix().replace("'", "''")
    name_sql = path.name.replace("'", "''")
    return (f"select *, '{name_sql}' as _source_file, now()::timestamp as _loaded_at "
            f"from read_csv('{path_sql}', header=true, all_varchar=true)")


def load_raw_file(stem: str, run_id: str = "manual") -> int:
    """Append-only load of one source into the raw schema (the persistent staging area).

    raw.* is never truncated. Each landing file (the baseline extract, Milestone 2 deltas,
    oversampled refresh windows) is ingested exactly once and recorded in
    audit.raw_ingest_manifest with its SHA-256, so a refresh appends only the batches it
    has not seen. A batch whose file was removed (generator --reset) or rewritten is
    retracted by its _source_file before the rest of the history is touched; every other
    row keeps its original _loaded_at.
    """
    table, expected = config.SOURCES[stem]
    files = [config.source_path(stem), *config.batch_files(stem)]
    current = {path.name: (path, _sha256(path)) for path in files}
    con = connect()
    try:
        con.execute(_MANIFEST_DDL)
        exists = con.execute(
            "select count(*) from information_schema.tables where table_schema || '.' || table_name = ?",
            [table]).fetchone()[0]
        manifest = dict(con.execute(
            "select source_file, file_sha256 from audit.raw_ingest_manifest where table_name = ?",
            [table]).fetchall())
        if not exists or not manifest:
            # first load, or a table built before the manifest existed: start the history
            con.execute(f"create or replace table {table} as {_select_file(files[0])} limit 0")
            con.execute("delete from audit.raw_ingest_manifest where table_name = ?", [table])
            manifest = {}
        for name, sha in sorted(manifest.items()):
            if name not in current or current[name][1] != sha:
                removed = con.execute(f"delete from {table} where _source_file = ?", [name]).fetchone()[0]
                con.execute("delete from audit.raw_ingest_manifest where table_name = ? and source_file = ?",
                            [table, name])
                log.warning("%s: retracted %s rows of %s batch %s", table, f"{removed:,}",
                            "removed" if name not in current else "rewritten", name)
        appended = 0
        for name, (path, sha) in current.items():
            if name in manifest and manifest[name] == sha:
                continue
            added = con.execute(f"insert into {table} by name {_select_file(path)}").fetchone()[0]
            con.execute("insert into audit.raw_ingest_manifest values (?, ?, ?, ?, ?, ?)",
                        [table, name, sha, added, run_id, datetime.now(timezone.utc).replace(tzinfo=None)])
            appended += added
            log.info("%s: appended %s rows from %s", table, f"{added:,}", name)
        n = _log_load(con, run_id, table)
    finally:
        con.close()
    if len(files) == 1 and n != expected:
        log.warning("%s: %s rows loaded, dataset guide says %s", table, n, expected)
    log.info("%s: %s rows appended this run, %s rows of history from %s file(s)",
             table, f"{appended:,}", f"{n:,}", len(files))
    return n


def run_checks(rel_path: str, run_id: str = "manual") -> list[dict]:
    """Each check query returns (check_name, severity, failed_rows). Results are stored in
    audit.dq_results; any failed 'error' check stops the pipeline."""
    path = config.SQL_DIR / rel_path
    con = connect()
    results = []
    try:
        for stmt in _split(path.read_text()):
            name, severity, failed = con.execute(stmt).fetchone()
            status = "PASS" if failed == 0 else ("FAIL" if severity == "error" else "WARN")
            con.execute(
                "insert into audit.dq_results values (?, ?, ?, ?, ?, ?, ?)",
                [run_id, Path(rel_path).name, name, severity, failed, status,
                 datetime.now(timezone.utc).replace(tzinfo=None)],
            )
            results.append({"check": name, "severity": severity, "failed_rows": failed, "status": status})
            log.info("[%s] %-60s failed_rows=%s", status, name, failed)
    finally:
        con.close()
    failures = [r for r in results if r["status"] == "FAIL"]
    if failures:
        raise ValueError(f"Data quality errors: {json.dumps(failures, indent=1)}")
    return results


def new_run_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
