"""Data ingestion layer: file-watcher -> batch and streaming load into Postgres staging.

Every few minutes the watcher compares the landing folders with ops.file_manifest by checksum.
Nothing new: the rest of the run is skipped. New or changed files: batch files are copied into the
ods schema, new IoT telemetry is replayed as a live stream, and the master pipeline is triggered.
Schedule: PHARMA_WATCHER_SCHEDULE (default every 5 minutes; "none" = manual).
"""
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.task_group import TaskGroup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from etl import config  # noqa: E402

_schedule = os.environ.get("PHARMA_WATCHER_SCHEDULE", "*/5 * * * *").strip()
SCHEDULE = None if _schedule.lower() in ("", "none", "manual") else _schedule


def _watch(ti, **_):
    from etl import ods

    pending = ods.pending_files()
    retracted = ods.retract_missing()
    print(f"{len(pending)} new or changed file(s), {retracted:,} rows retracted")
    ti.xcom_push(key="pending", value=pending)
    return bool(pending or retracted)


def _load(stem):
    def run(ti, run_id, **_):
        from etl import ods

        files = [f for f in ti.xcom_pull(task_ids="watch_landing_folders", key="pending") or []
                 if f["source"] == stem and f["mode"] == "batch"]
        return sum(ods.load_batch_file(stem, f["path"], run_id) for f in files)
    return run


def _stream(ti, run_id, **_):
    from etl import ods

    files = [f for f in ti.xcom_pull(task_ids="watch_landing_folders", key="pending") or [] if f["mode"] == "stream"]
    return [ods.stream_file(f["path"], run_id, target_eps=int(os.environ.get("PHARMA_STREAM_EPS", "400")))
            for f in files]


with DAG(
    dag_id="pharma_ingestion_file_watcher",
    description="Watch the landing folders, load new files into Postgres staging and start the pipeline",
    doc_md=__doc__,
    start_date=datetime(2026, 1, 1),
    schedule=SCHEDULE,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    default_args={"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(seconds=30),
                  "execution_timeout": timedelta(minutes=30)},
    tags=["milestone-4", "ingestion", "data-engineering", "postgres"],
) as dag:
    watch = ShortCircuitOperator(task_id="watch_landing_folders", python_callable=_watch)
    with TaskGroup("batch_load", tooltip="One COPY per new file into the ods schema") as batch:
        previous = None
        for source in config.SOURCES:
            load = PythonOperator(task_id=f"load_{source}", python_callable=_load(source))
            if previous:
                previous >> load
            previous = load
    stream = PythonOperator(task_id="stream_iot_telemetry", python_callable=_stream)
    trigger = TriggerDagRunOperator(task_id="start_master_pipeline", trigger_dag_id="pharma_master_pipeline")
    watch >> batch >> stream >> trigger
