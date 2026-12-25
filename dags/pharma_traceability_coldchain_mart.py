"""Phase 3 - End-to-End Traceability & Cold Chain Performance mart (micro-batch DAG).

The task logic lives in etl/p3_traceability.py (Airflow-free, also runnable as
`python -m etl.p3_traceability`); this file only wires it into a modular DAG.

High-frequency schedule: set PHARMA_P3_SCHEDULE to a cron between "*/1 * * * *" and
"*/5 * * * *" (default every 5 minutes), or to "none" for manual triggers only. The DAG
is created paused. Every run is an idempotent micro-batch: it appends only landing files it
has not seen, rebuilds exactly the SnapshotDate partitions those files touch (delete +
insert, parquet directory rewritten), and is a ~10 s no-op when nothing new has landed.
Trigger with {"full_rebuild": true} to recompute every partition.

Requires pharma_sdi_data_mart to have run once (conformed Dim_Medicine and Dim_Date).
DuckDB allows one writer: a run skips itself while the SDI or Phase 2 DAG is running, and a
scheduled run also while pharma_master_pipeline is running.
"""
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from etl import p3_traceability as p3  # noqa: E402

OTHER_WAREHOUSE_WRITERS = ("pharma_sdi_data_mart", "pharma_inventory_expiry_mart")


def _schedule():
    value = os.environ.get("PHARMA_P3_SCHEDULE", "*/5 * * * *").strip()
    return None if value.lower() in ("", "none", "manual") else value


def _guard_single_writer(dag_run, **_):
    from airflow.models import DagRun
    from airflow.utils.state import DagRunState

    writers = OTHER_WAREHOUSE_WRITERS
    if dag_run.run_type == "scheduled":      # the master pipeline starts this DAG itself when it is its turn
        writers += ("pharma_master_pipeline",)
    busy = [d for d in writers if DagRun.find(dag_id=d, state=DagRunState.RUNNING)]
    if busy:
        raise AirflowSkipException(f"{busy} is writing pharma_sdi.duckdb; this micro-batch waits for the next slot")


def _plan(run_id, params, **_):
    return p3.plan_microbatch(run_id, full_rebuild=bool(params.get("full_rebuild")))


def _task(task_id, fn, **kwargs):
    return PythonOperator(task_id=task_id, python_callable=fn, **kwargs)


with DAG(
    dag_id="pharma_traceability_coldchain_mart",
    description="Phase 3 traceability & cold chain performance mart (idempotent micro-batches)",
    start_date=datetime(2026, 1, 1),
    schedule=_schedule(),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(minutes=15),
    is_paused_upon_creation=True,
    params={"full_rebuild": Param(False, type="boolean", description="Recompute every SnapshotDate partition")},
    default_args={"owner": "traceability-coldchain-mart", "retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["milestone-4", "phase-3", "traceability", "cold-chain", "micro-batch", "duckdb"],
) as dag:
    with TaskGroup("ingest", tooltip="Single-writer guard, setup and append-only raw ingestion") as ingest:
        guard = _task("guard_single_writer", _guard_single_writer)
        init = _task("initialize_phase3_objects", p3.initialize)
        load = _task("append_new_landing_files", p3.ingest)
        guard >> init >> load

    with TaskGroup("conform", tooltip="Typed staging views and conformed dimensions") as conform:
        stage = _task("stage_sources_03_04_07", p3.stage)
        dims = _task("build_facility_vehicle_device_dims", p3.build_dimensions)
        stage >> dims

    with TaskGroup("micro_batch", tooltip="Plan and rebuild the touched SnapshotDate partitions") as micro:
        plan = _task("plan_pending_partitions", _plan)
        build = _task("rebuild_partitions_and_trace", p3.build_partitions)
        plan >> build

    with TaskGroup("publish", tooltip="DQ gate, mart views, watermark commit and CSV export") as publish:
        dq = _task("phase3_data_quality", p3.run_dq)
        marts = _task("create_phase3_mart_views", p3.build_marts)
        commit = _task("commit_watermark_and_export", p3.commit_and_export)
        dq >> marts >> commit

    ingest >> conform >> micro >> publish
