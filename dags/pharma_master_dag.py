"""Master pipeline: the three data marts in dependency order, then dashboards and metrics.

sales & demand mart -> inventory mart -> traceability mart -> Power BI tables -> metrics -> SLA log

Each mart keeps its own DAG. This one starts them and waits for each to succeed before the next
begins, so two marts never write to the DuckDB file at the same time.
"""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

# mart DAG -> SLA target in minutes
MARTS = {
    "pharma_sdi_data_mart": ("sales_and_demand_mart", 20),
    "pharma_inventory_expiry_mart": ("inventory_expiry_mart", 12),
    "pharma_traceability_coldchain_mart": ("traceability_cold_chain_mart", 15),
}
SLA_MINUTES = {"publish_power_bi_tables": 5, "measure_storage": 5, "benchmark_dashboard_queries": 5}


def _traceability_idle():
    """The micro-batch DAG skips itself while this pipeline runs; wait for one that had already started."""
    from airflow.models import DagRun
    from airflow.utils.state import DagRunState

    return not DagRun.find(dag_id="pharma_traceability_coldchain_mart", state=DagRunState.RUNNING)


def _publish(run_id, **_):
    from etl import observability

    return observability.publish_bi(run_id)


def _storage(run_id, **_):
    from etl import observability

    return observability.snapshot_storage(run_id)


def _queries(run_id, **_):
    from etl import observability

    return observability.benchmark_queries(run_id)


def _sla(dag_run, run_id, **_):
    """Log every stage against its target, also when the pipeline stopped half-way."""
    from etl import observability

    targets = {f"marts.{task}": (task, minutes) for task, minutes in MARTS.values()}
    targets |= {task: (task, minutes) for task, minutes in SLA_MINUTES.items()}
    stages = []
    for instance in dag_run.get_task_instances():
        if instance.task_id in targets:
            stage, minutes = targets[instance.task_id]
            stages.append({"stage": stage, "started_at": instance.start_date, "ended_at": instance.end_date,
                           "sla_seconds": minutes * 60, "status": str(instance.state)})
    stages.append({"stage": "whole_pipeline", "started_at": dag_run.start_date, "ended_at": datetime.now(timezone.utc),
                   "sla_seconds": 45 * 60,
                   "status": "success" if all(s["status"] == "success" for s in stages) else "failed"})
    observability.record_pipeline(run_id, stages)
    failed = [s["stage"] for s in stages if s["status"] != "success"]
    if failed:
        raise RuntimeError(f"Stages without success: {failed}")


with DAG(
    dag_id="pharma_master_pipeline",
    description="Run the three marts in order, refresh the Power BI tables and log metrics",
    doc_md=__doc__,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["milestone-4", "master", "data-engineering", "bonus"],
) as dag:
    with TaskGroup("marts", tooltip="Each mart starts only after the previous one succeeded") as marts:
        previous = None
        for mart_dag, (task, minutes) in MARTS.items():
            run = TriggerDagRunOperator(
                task_id=task, trigger_dag_id=mart_dag, wait_for_completion=True, poke_interval=15,
                allowed_states=["success"], failed_states=["failed"], retries=0,
                execution_timeout=timedelta(minutes=60))
            if previous:
                previous >> run
            previous = run
    publish = PythonOperator(task_id="publish_power_bi_tables", python_callable=_publish)
    storage = PythonOperator(task_id="measure_storage", python_callable=_storage)
    queries = PythonOperator(task_id="benchmark_dashboard_queries", python_callable=_queries)
    sla = PythonOperator(task_id="log_sla", python_callable=_sla, trigger_rule=TriggerRule.ALL_DONE, retries=0)
    idle = PythonSensor(task_id="wait_for_running_micro_batch", python_callable=_traceability_idle,
                        poke_interval=10, timeout=30 * 60, mode="reschedule")
    idle >> marts >> publish >> storage >> queries >> sla
