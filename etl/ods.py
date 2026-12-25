"""Ingestion and staging layer: landing files -> Postgres Operational Data Store (ODS).

The file-watcher DAG calls these functions; they import nothing from Airflow.

  pending_files()      files in data/raw, data/incremental and data/oversampled that the ODS has not
                       loaded yet (compared by SHA-256), each marked 'batch' or 'stream'
  load_batch_file()    COPY one CSV file into ods.<source>; duration, rows and outcome go to
                       ops.batch_load
  stream_file()        replay one IoT file as live telemetry: a producer thread emits readings at a
                       target rate, the consumer validates each one, commits micro-batches and
                       writes throughput, latency and rejects to ops.stream_window
  retract_missing()    delete rows of a landing file that was removed

Connection: PHARMA_ODS_DSN (libpq string). The database is created on first use.
"""
from __future__ import annotations

import csv
import gzip
import logging
import os
import queue
import random
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values

from etl import config
from etl.db import _sha256

log = logging.getLogger(__name__)

DSN = os.environ.get("PHARMA_ODS_DSN", "host=postgres port=5432 user=airflow password=airflow dbname=pharma_ods")
IOT_STEM = "07_iot_streaming_data"
STREAM_FIELDS = ("SensorReadingID", "DeviceID", "EventTimestampUTC", "TemperatureC", "RelativeHumidityPct")

DDL = """
select pg_advisory_xact_lock(29080);
create schema if not exists ods;
create schema if not exists ops;
create schema if not exists bi;
create table if not exists ops.file_manifest (
    source text, source_file text, sha256 text, mode text, rows_loaded bigint, loaded_at timestamptz,
    primary key (source, source_file));
create table if not exists ops.batch_load (
    load_id bigserial primary key, run_id text, source text, source_file text, file_mb double precision,
    started_at timestamptz, ended_at timestamptz, duration_seconds double precision,
    rows_loaded bigint, status text, error text);
create table if not exists ops.stream_run (
    stream_id bigserial primary key, run_id text, source_file text, started_at timestamptz, ended_at timestamptz,
    duration_seconds double precision, events_received bigint, events_ingested bigint, events_rejected bigint,
    injected_malformed bigint, target_eps integer, status text, error text);
create table if not exists ops.stream_window (
    stream_id bigint, window_no integer, window_end timestamptz, elapsed_seconds double precision,
    window_seconds double precision, events_received integer, events_ingested integer, events_rejected integer,
    throughput_eps double precision, avg_latency_seconds double precision, max_latency_seconds double precision);
create table if not exists ops.stream_reject (
    stream_id bigint, rejected_at timestamptz, reason text, payload text);
create table if not exists ops.query_log (
    query_id bigserial primary key, run_id text, executed_at timestamptz, purpose text, dashboard text, widget text,
    duration_ms double precision, rows_returned bigint, status text, error text);
create table if not exists ops.storage_snapshot (
    run_id text, measured_at timestamptz, layer text, domain text, object_name text,
    row_count bigint, size_mb double precision, min_date date, max_date date, year_months integer);
create table if not exists ops.pipeline_stage (
    run_id text, stage text, started_at timestamptz, ended_at timestamptz, duration_seconds double precision,
    sla_seconds integer, within_sla boolean, status text);
-- Power BI reads the logs through these views: same rows, timestamps as plain UTC.
do $$
declare t text; cols text;
begin
    foreach t in array array['batch_load','stream_run','stream_window','stream_reject','query_log','storage_snapshot',
                             'pipeline_stage'] loop
        if to_regclass('bi.log_' || t) is null then
            select string_agg(case when data_type = 'timestamp with time zone'
                                   then format('%1$I at time zone ''UTC'' as %1$I', column_name)
                                   else quote_ident(column_name) end, ', ' order by ordinal_position)
              into cols from information_schema.columns where table_schema = 'ops' and table_name = t;
            execute format('create view bi.%I as select %s from ops.%I', 'log_' || t, cols, t);
        end if;
    end loop;
end $$;
"""


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _ensure_database() -> None:
    params = psycopg2.extensions.parse_dsn(DSN)
    name = params.pop("dbname")
    admin = psycopg2.connect(dbname=os.environ.get("PHARMA_ODS_ADMIN_DB", "airflow"), **params)
    try:
        admin.autocommit = True
        with admin.cursor() as cur:
            cur.execute("select 1 from pg_database where datname = %s", [name])
            if not cur.fetchone():
                cur.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
                log.info("created database %s", name)
    finally:
        admin.close()


@contextmanager
def connect():
    con = psycopg2.connect(DSN)
    try:
        yield con
    finally:
        con.close()


def initialize() -> None:
    _ensure_database()
    with connect() as con, con, con.cursor() as cur:
        cur.execute(DDL)


def _open(path: Path):
    return gzip.open(path, "rt", encoding="utf-8", newline="") if path.suffix == ".gz" \
        else path.open("r", encoding="utf-8", newline="")


def table_name(stem: str) -> str:
    return config.SOURCES[stem][0].split(".", 1)[1]


def _create_table(cur, stem: str, header: list[str]) -> None:
    columns = [sql.SQL("{} text").format(sql.Identifier(c)) for c in header]
    cur.execute(sql.SQL(
        "create table if not exists ods.{} ({}, _source_file text, _loaded_at timestamptz default now(), "
        "_event_created_at timestamptz)").format(sql.Identifier(table_name(stem)), sql.SQL(", ").join(columns)))
    cur.execute("""select column_name from information_schema.columns
                   where table_schema = 'ods' and table_name = %s and left(column_name, 1) <> '_'""", [table_name(stem)])
    known = {r[0] for r in cur.fetchall()}
    if set(header) != known:
        raise ValueError(f"schema mismatch in {stem}: missing {sorted(known - set(header))}, "
                         f"unexpected {sorted(set(header) - known)}")


def landing_files(stem: str) -> list[Path]:
    """Files ready to load. A generated batch counts as landed once its manifest exists (written last)."""
    ready = [config.source_path(stem)]
    for path in config.batch_files(stem):
        if "__refresh_" in path.name:
            label = path.name.split("__", 1)[1].split(".", 1)[0]
            if not (path.parent / f"{label}_manifest.json").exists():
                continue
        ready.append(path)
    return ready


def pending_files() -> list[dict]:
    initialize()
    with connect() as con, con.cursor() as cur:
        cur.execute("select source, source_file, sha256 from ops.file_manifest")
        known = {(s, f): h for s, f, h in cur.fetchall()}
    pending = []
    for stem in config.SOURCES:
        for path in landing_files(stem):
            if known.get((stem, path.name)) != _sha256(path):
                stream = stem == IOT_STEM and "__refresh_" in path.name
                pending.append({"source": stem, "path": str(path), "mode": "stream" if stream else "batch"})
    return pending


def retract_missing() -> int:
    removed = 0
    with connect() as con, con, con.cursor() as cur:
        cur.execute("select source, source_file from ops.file_manifest")
        for stem, name in cur.fetchall():
            if name not in {p.name for p in landing_files(stem)}:
                cur.execute(sql.SQL("delete from ods.{} where _source_file = %s").format(
                    sql.Identifier(table_name(stem))), [name])
                removed += cur.rowcount
                cur.execute("delete from ops.file_manifest where source = %s and source_file = %s", [stem, name])
    return removed


def _record_file(cur, stem: str, path: Path, mode: str, rows: int) -> None:
    cur.execute("""insert into ops.file_manifest values (%s, %s, %s, %s, %s, now())
                   on conflict (source, source_file) do update set sha256 = excluded.sha256, mode = excluded.mode,
                       rows_loaded = excluded.rows_loaded, loaded_at = excluded.loaded_at""",
                [stem, path.name, _sha256(path), mode, rows])


# ---------------------------------------------------------------- batch
def load_batch_file(stem: str, path: str | Path, run_id: str = "manual") -> int:
    """Replace the rows of one landing file in a single transaction and log the load."""
    path = Path(path)
    started, clock = _now(), time.perf_counter()
    rows, status, error = 0, "success", None
    try:
        with connect() as con, con, con.cursor() as cur:
            with _open(path) as stream:
                header = next(csv.reader(stream))
            _create_table(cur, stem, header)
            target = sql.Identifier(table_name(stem))
            cur.execute(sql.SQL("delete from ods.{} where _source_file = %s").format(target), [path.name])
            cur.execute(sql.SQL("alter table ods.{} alter column _source_file set default {}").format(
                target, sql.Literal(path.name)))
            with _open(path) as stream:
                cur.copy_expert(sql.SQL("copy ods.{} ({}) from stdin with (format csv, header true)").format(
                    target, sql.SQL(", ").join(map(sql.Identifier, header))), stream, size=1 << 20)
                rows = cur.rowcount
            _record_file(cur, stem, path, "batch", rows)
    except Exception as exc:
        rows, status, error = 0, "failed", str(exc)[:500]
        raise
    finally:
        with connect() as con, con, con.cursor() as cur:
            cur.execute("""insert into ops.batch_load (run_id, source, source_file, file_mb, started_at, ended_at,
                               duration_seconds, rows_loaded, status, error)
                           values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                        [run_id, stem, path.name, round(path.stat().st_size / 2**20, 3) if path.exists() else None,
                         started, _now(), round(time.perf_counter() - clock, 3), rows, status, error])
    log.info("%s: %s rows in %.1f s", path.name, f"{rows:,}", time.perf_counter() - clock)
    return rows


# ---------------------------------------------------------------- stream
def _corrupt(row: dict, rng: random.Random) -> dict:
    """A damaged copy of a reading, as a faulty logger would send it."""
    bad = dict(row)
    fault = rng.choice(("null key", "bad timestamp", "bad number", "missing field"))
    if fault == "null key":
        bad["SensorReadingID"] = ""
    elif fault == "bad timestamp":
        bad["EventTimestampUTC"] = "not-a-time"
    elif fault == "bad number":
        bad["TemperatureC"] = "ERR"
    else:
        bad.pop("DeviceID")
    return bad


def _validate(row: dict, header: list[str]) -> None:
    missing = [c for c in header if c not in row]
    if missing:
        raise ValueError(f"schema mismatch: missing {missing[0]}")
    for column in STREAM_FIELDS[:3]:
        if not row[column]:
            raise ValueError(f"null key: {column}")
    try:
        datetime.strptime(row["EventTimestampUTC"], "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        raise ValueError("invalid timestamp: EventTimestampUTC") from None
    for column in STREAM_FIELDS[3:]:
        try:
            float(row[column])
        except (TypeError, ValueError):
            raise ValueError(f"invalid number: {column}") from None


def stream_file(path: str | Path, run_id: str = "manual", target_eps: int = 400, malformed_rate: float = 0.005,
                commit_every: int = 200, window_seconds: float = 2.0, seed: int = 7) -> dict:
    """Replay one IoT file through a producer thread and a validating consumer.

    The replay is restartable: rows of an unfinished attempt are removed first, and the file is
    recorded in ops.file_manifest only when every reading has been committed. Malformed messages
    are extra, damaged copies of real readings, so no source reading is ever lost.
    """
    path, rng = Path(path), random.Random(seed)
    with _open(path) as stream:
        reader = csv.DictReader(stream)
        header, rows = list(reader.fieldnames), list(reader)
    inbox: queue.Queue = queue.Queue(maxsize=target_eps * 5)
    started, clock = _now(), time.perf_counter()
    stop, injected = threading.Event(), [0]

    def produce():
        sent = 0
        try:
            for row in rows:
                messages = [row]
                if rng.random() < malformed_rate:
                    messages.append(_corrupt(row, rng))
                    injected[0] += 1
                for message in messages:
                    wait = clock + sent / target_eps - time.perf_counter()
                    if wait > 0:
                        time.sleep(wait)
                    while not stop.is_set():
                        try:
                            inbox.put((_now(), message), timeout=1)
                            break
                        except queue.Full:
                            continue
                    sent += 1
                    if stop.is_set():
                        return
        finally:
            while not stop.is_set():
                try:
                    inbox.put(None, timeout=1)
                    break
                except queue.Full:
                    continue

    total = {"received": 0, "ingested": 0, "rejected": 0}
    status, error = "success", None
    con = psycopg2.connect(DSN)
    try:
        with con, con.cursor() as cur:
            _create_table(cur, IOT_STEM, header)
            cur.execute("delete from ods.iot_streaming_data where _source_file = %s", [path.name])
            cur.execute("""insert into ops.stream_run (run_id, source_file, started_at, target_eps, status)
                           values (%s, %s, %s, %s, 'running') returning stream_id""",
                        [run_id, path.name, started, target_eps])
            stream_id = cur.fetchone()[0]
        insert = sql.SQL("insert into ods.iot_streaming_data ({}, _source_file, _event_created_at) values %s").format(
            sql.SQL(", ").join(map(sql.Identifier, header)))
        producer = threading.Thread(target=produce, name="iot-producer", daemon=True)
        producer.start()
        good, bad, window = [], [], {"received": 0, "latency": [], "rejected": 0, "start": time.perf_counter(), "no": 0}

        def commit():
            if good or bad:
                with con, con.cursor() as cur:
                    if good:
                        execute_values(cur, insert.as_string(con),
                                       [[*(r[c] or None for c in header), path.name, t] for t, r in good], page_size=500)
                    if bad:
                        execute_values(cur, "insert into ops.stream_reject values %s",
                                       [(stream_id, _now(), reason, str(r)[:1000]) for reason, r in bad])
                done = _now()
                window["latency"] += [(done - t).total_seconds() for t, _ in good]
                total["ingested"] += len(good)
                good.clear(), bad.clear()

        def close_window():
            seconds = time.perf_counter() - window["start"]
            if not window["received"]:
                return
            window["no"] += 1
            lat = window["latency"]
            with con, con.cursor() as cur:
                cur.execute("insert into ops.stream_window values (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                            [stream_id, window["no"], _now(), round(time.perf_counter() - clock, 3), round(seconds, 3),
                             window["received"], len(lat), window["rejected"], round(len(lat) / seconds, 2),
                             round(sum(lat) / len(lat), 4) if lat else None, round(max(lat), 4) if lat else None])
            window.update(received=0, latency=[], rejected=0, start=time.perf_counter())

        while True:
            try:
                item = inbox.get(timeout=0.5)
            except queue.Empty:
                commit()
                continue
            if item is None:
                break
            created, row = item
            total["received"] += 1
            window["received"] += 1
            try:
                _validate(row, header)
                good.append((created, row))
            except ValueError as exc:
                total["rejected"] += 1
                window["rejected"] += 1
                bad.append((str(exc), row))
            if len(good) + len(bad) >= commit_every:
                commit()
            if time.perf_counter() - window["start"] >= window_seconds:
                commit()
                close_window()
        commit()
        close_window()
        producer.join(timeout=5)
        if total["ingested"] != len(rows):
            raise RuntimeError(f"{path.name}: {total['ingested']} of {len(rows)} readings ingested")
        with con, con.cursor() as cur:
            _record_file(cur, IOT_STEM, path, "stream", total["ingested"])
    except Exception as exc:
        status, error = "failed", str(exc)[:500]
        con.rollback()
        raise
    finally:
        stop.set()
        seconds = round(time.perf_counter() - clock, 3)
        if "stream_id" in locals():
            with con, con.cursor() as cur:
                cur.execute("""update ops.stream_run set ended_at = %s, duration_seconds = %s, events_received = %s,
                                   events_ingested = %s, events_rejected = %s, injected_malformed = %s,
                                   status = %s, error = %s where stream_id = %s""",
                            [_now(), seconds, total["received"], total["ingested"], total["rejected"], injected[0],
                             status, error, stream_id])
        con.close()
    result = {**total, "seconds": seconds, "eps": round(total["ingested"] / seconds, 1)}
    log.info("%s streamed: %s", path.name, result)
    return result
