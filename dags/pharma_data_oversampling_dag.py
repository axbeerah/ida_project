"""Data oversampling layer: generate the next refresh window for all 7 source files.

Trigger it by hand. It writes data/oversampled/<source>__refresh_N.csv.gz and, last of all,
refresh_N_manifest.json. The file-watcher picks the batch up from there, so one click on this DAG
moves new data through staging, the three marts and the dashboards.
"""
import json
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from etl import config  # noqa: E402

LABELS = ["refresh_1", "refresh_2", "refresh_3", "refresh_4"]
SCRIPT = PROJECT_ROOT / "scripts" / "oversample_pharma_data.py"


def _choose_window(params, **_):
    if params["batch_label"] != "next":
        return params["batch_label"]
    for label in LABELS:
        if not (config.OVERSAMPLE_DIR / f"{label}_manifest.json").exists():
            return label
    raise AirflowFailException("All four quarterly windows of 2026 are generated already.")


def _generate(ti, params, **_):
    label = ti.xcom_pull(task_ids="choose_refresh_window")
    result = subprocess.run(
        [sys.executable, str(SCRIPT), "--batch-label", label, "--scale-factor", str(params["scale_factor"]),
         "--seed", str(params["seed"])], capture_output=True, text=True, cwd=PROJECT_ROOT)
    print(result.stdout)
    if result.returncode:
        raise RuntimeError(result.stderr[-2000:])
    return label


def _report(ti, **_):
    label = ti.xcom_pull(task_ids="generate_seven_source_files")
    manifest = json.loads((config.OVERSAMPLE_DIR / f"{label}_manifest.json").read_text(encoding="utf-8"))
    rows = {stem: f["rows"] for stem, f in manifest["files"].items()}
    print(f"{label}: {manifest['window_start']} to {manifest['window_end']}, {sum(rows.values()):,} new rows")
    return rows


with DAG(
    dag_id="pharma_data_oversampling",
    description="Generate the next quarterly batch for all 7 source files",
    doc_md=__doc__,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "batch_label": Param("next", enum=["next", *LABELS], description="next = the first window not generated yet"),
        "scale_factor": Param(1.0, type="number", minimum=0.05, maximum=10, description="Volume multiplier"),
        "seed": Param(20260101, type="integer", description="Same seed, same files"),
    },
    default_args={"owner": "data-engineering", "retries": 0, "execution_timeout": timedelta(minutes=30)},
    tags=["milestone-4", "oversampling", "data-engineering"],
) as dag:
    choose = PythonOperator(task_id="choose_refresh_window", python_callable=_choose_window)
    generate = PythonOperator(task_id="generate_seven_source_files", python_callable=_generate)
    report = PythonOperator(task_id="report_generated_rows", python_callable=_report)
    choose >> generate >> report
