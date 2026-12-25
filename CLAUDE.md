# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A data warehouse course project (pharmaceutical supply chain) built on **DuckDB** and orchestrated by **Apache Airflow 2.10.5**. Two DAGs write to the same DuckDB file, `warehouse/pharma_sdi.duckdb`, which the DAGs rebuild and git ignores:

- `pharma_sdi_data_mart` (`dags/pharma_sdi_data_mart_dag.py`): the Milestone 1/2 Sales & Demand Intelligence mart.
- `pharma_inventory_expiry_mart` (`dags/pharma_inventory_expiry_mart.py`): the Phase 2 / Milestone 3 Inventory, Expiry & Replenishment mart. It **requires the SDI DAG to have run first**, because it checks for `dwh.dim_medicine`, `dwh.dim_warehouse` and `dwh.fact_inventory_snapshot`.

`milestone_*/` folders hold graded deliverables (Excel, PDF, video). Don't regenerate or edit them unless asked.

## Commands

```bash
# Docker (the scheduler/webserver mount dags, etl, sql, data, warehouse, exports, dashboard)
docker compose up --build                      # UI is on host port 8081 (compose maps 8081:8080), admin/admin
docker compose exec airflow-scheduler airflow dags trigger pharma_sdi_data_mart
docker compose exec airflow-scheduler airflow dags trigger pharma_sdi_data_mart -c '{"oversample_factor": 2}'
docker compose exec airflow-scheduler airflow dags trigger pharma_inventory_expiry_mart

# Without Docker (Linux/macOS/WSL, Python 3.12): installs Airflow into .venv and runs `airflow dags test`
bash scripts/run_local.sh [oversample_factor]

# Tests and verification (plain scripts, no pytest; each runs against a temporary DuckDB)
python tests/test_scd2_dim_medicine.py         # SCD2 on DimMedicine
python scripts/verify_m2_dual_refresh.py       # SDI baseline + incremental refresh, end to end
python scripts/verify_p2_dual_refresh.py       # Phase 2 baseline + incremental refresh (stubs out airflow imports)
python scripts/verify_p2_independent.py        # Phase 2 KPIs recomputed from the raw CSVs with pandas
python tests/test_p2_reconcile.py              # the P2_DQ_08..11 gates catch the errors they were written for

# Incremental delta batches
python scripts/simulate_refresh_batch.py --apply | --reset [--clear-history]          # writes data/incremental/
python -m scripts.simulate_p2_refresh_batch --reset --clear-history                    # data/incremental_p2/

# Data Oversampling Layer: two forward windows across all 7 sources -> data/oversampled/
python scripts/oversample_pharma_data.py --batch-label refresh_1 [--scale-factor 1.0] [--seed 20260101] [--dry-run]
python scripts/oversample_pharma_data.py --batch-label refresh_2          # requires refresh_1; --reset removes both
python scripts/verify_oversampling_refresh.py [--input-dir DIR]           # M1 + P2 pipelines x3 in a temp DuckDB (~5 min)
python scripts/generate_oversampling_report.py [--input-dir DIR]          # docs/Data_Oversampling_Methodology_Report.pdf (needs reportlab)

# Phase 3 traceability / cold-chain mart (micro-batch; needs the SDI DAG run once)
python -m etl.p3_traceability [--full-rebuild]   # same code as the DAG pharma_traceability_coldchain_mart
python scripts/generate_phase_excel_files.py     # exports/Phase{1,2,3}_*.xlsx, read-only DB, Excel-COM verified

# Ad-hoc read-only queries against the warehouse
python scripts/query.py q1                     # shortcuts: q1 q2 q3 kpi whatif ci dq, or pass raw SQL

# Dashboards (Refresh / auto-poll need HTTP; file:// falls back to the embedded snapshot)
python -m http.server 8000 --directory dashboard
```

The only Python dependency outside Airflow is `duckdb==1.1.3`.

## Architecture

### SDI pipeline (Milestone 1/2)
Layers are DuckDB schemas, created in `sql/00_setup/00_create_schemas.sql`: `raw` → `stg` → `dwh` → `mart`, plus `sandbox` (oversampled data, never mixed into the real facts) and `audit` (`load_log`, `dq_results`, `refresh_history`). The same file defines the SQL cleaning macros that staging SQL relies on (`clean_txt`, `clean_id`, `yes_no`, `flag01`, `std_na`, ...).

- **The DAG is thin; the logic lives in SQL files.** Each `PythonOperator` calls `etl/db.py` helpers:
  - `run_sql_file(rel_path, params=..., log_tables=[...])`: splits the file on `;` at line ends, after stripping `--` comments. So **never put `;` or `--` inside string literals**. `{{name}}` placeholders are replaced textually from DAG params (`params_from_dag` in the DAG maps placeholder → param). Tables listed in `log_tables` get their row counts written to `audit.load_log`.
  - `load_raw_file(stem)`: **append-only**. `raw.*` is the persistent historical store and is never truncated. The baseline `data/raw/<stem>.csv(.gz)` and every batch from `config.batch_files(stem)` (`data/incremental/<stem>_delta*.csv`, then `data/oversampled/<stem>__refresh_N.csv.gz`) are each inserted once, **as all-varchar** (this keeps GTIN leading zeros), and logged with their SHA-256 in `audit.raw_ingest_manifest`. A batch whose file was deleted or rewritten is retracted by `_source_file`; all other rows keep their original `_loaded_at`. A table without manifest rows (a pre-manifest DB) is rebuilt once. Typing happens in staging. Expected row counts live in `etl/config.py:SOURCES`.
  - `run_checks(rel_path)`: every statement in a DQ file must return exactly one row `(check_name, severity, failed_rows)`. Results go to `audit.dq_results`. A nonzero `error` check fails the task; `warn` only logs.
- **Dimensions** keep persistent surrogate keys across runs, have `-1` "Unknown" members, and use SCD Type 2 on medicine prices (`CurrentFlag`, `EffectiveFromDate/ToDate`, open end `9999-12-31`) and SCD Type 1 elsewhere. Type 1 attributes overwrite *all* versions. **Facts** are fully reloaded every run.
- `etl/export.py:export_query_layer` writes each `MART_OBJECTS` view to `exports/<view>.csv`, upserts a row in `audit.refresh_history` (keyed by `run_id`), and builds `dashboard/data.json`. It then compiles `dashboard/index.html` by replacing the marker `/*__DASHBOARD_DATA__*/null` in `dashboard/template.html`. **Edit `template.html`, not `index.html`**, which is generated. A new mart view must be added to `MART_OBJECTS` before it gets exported.
- `etl/config.py` resolves every path from `PHARMA_DWH_HOME` (set to `/opt/airflow/project` in Docker) and the DB path from `PHARMA_DWH_DB`. Tests point the latter at a temp file.

### Phase 2 inventory pipeline (Milestone 3)
This pipeline is self-contained in `dags/pharma_inventory_expiry_mart.py` and `sql/phase2_inventory/01..06_*.sql`. It **does not use `etl/config.py` paths or `db.run_sql_file`**; it has its own `_run_sql_file`, which reuses `db._split`, and its own paths.
- It stages into a separate `staging` schema (not `stg`), builds dims and the supply facts (`dwh.fact_manufacturing`, `dwh.fact_manufacturer_delivery`), writes Hive-style partitions to `warehouse/partitions/fact_inventory_snapshot/SnapshotDate=*` (cleared every run), and creates `mart.p2_*` views.
- SQL placeholders: `{{project_root}}`, `{{partition_dir}}`, and `{{p2_manufacturing_files}}` / `{{p2_delivery_files}}` / `{{p2_warehouse_files}}`. The last three expand to a DuckDB list literal of the raw file plus every `data/incremental_p2/<stem>*.csv(.gz)`. The `*_delta_template.csv.gz` files there are header-only.
- The P2 DQ SQL (`02_dq_p2.sql`, `04_partition_p2.sql`) writes its results into `audit.dq_results` itself (check names `P2_DQ_xx`, severity `blocking`); it does not go through `run_checks`. DuckDB has no `RAISE`, so to fail the task the SQL casts a failure message to `integer`, which raises a conversion error. `P2_DQ_06` (no `-1` keys in the inventory fact) is checked in Python by `_check_fact_keys`. `06_reconcile_p2.sql` (`P2_DQ_08`..`11`) runs after the marts and before the export, and compares facts and marts with staging.
- Supply facts are fully reloaded from staging. `fact_inventory_snapshot.LotKey` is always the `dwh.dim_lot` key; the Phase 2 lot dimension key is in `BatchWarehouseKey`.
- KPI rules: the stock date is the last `SnapshotDate` (never `current_date`), stock is the sum of every lot's latest snapshot (`mart.p2_current_lot`), and FEFO counts only dispatches with at least two unexpired batches (`mart.p2_fefo_event`). Bump `METRIC_VERSION` in the DAG when a KPI definition changes.
- Export: `exports/p2_*.csv`, `audit.p2_refresh_history`, and `dashboard/inventory_data.json`. It then compiles `dashboard/inventory.html` from `inventory_template.html` (marker `/*__INVENTORY_DATA__*/null`).

## Engineering rules for Milestones 3 and 4 (non-negotiable)

1. **Extend, don't break.** Keep these working while you extend them: Phase 1 SDI (`dashboard/index.html`, `pharma_sdi_data_mart`), Phase 2 Inventory/Expiry (`dashboard/inventory.html`, `pharma_inventory_expiry_mart`), and the Traceability tables and DAGs. Add new layers next to them; don't rewrite them.
2. **One writer only.** Open `warehouse/pharma_sdi.duckdb` with `duckdb.connect(path, read_only=True)` in every audit script, dashboard builder and Excel generator (as `scripts/query.py` already does). Real-time simulators must not write directly. They push events into a micro-batch buffer, and a single dedicated writer thread flushes it, so concurrent reads and writes don't fail with DuckDB `IOException` lock errors.
3. **Container paths.** Inside Docker the repo is at `/opt/airflow/project`, so the warehouse is `/opt/airflow/project/warehouse/pharma_sdi.duckdb`. In Git Bash on the Windows host, prefix commands that pass Linux container paths with `MSYS_NO_PATHCONV=1`. Example: `MSYS_NO_PATHCONV=1 docker compose exec airflow-scheduler python /opt/airflow/project/scripts/...`.
4. **Lightweight simulators.** Docker/WSL2 has about 3.8 GiB of RAM. Multi-threaded simulators must expose `--workers`, `--events-per-sec` and `--duration-sec` flags and default to small values.
5. **Gitignore.** Keep `warehouse/*.duckdb` (plus `.duckdb.wal`), `warehouse/partitions/` and `docker-compose.override.yml` excluded in `.gitignore`.

### Phase 3 traceability & cold-chain pipeline (Milestone 4)
- The logic is in `etl/p3_traceability.py`, which has no Airflow imports. `dags/pharma_traceability_coldchain_mart.py` only wires it together. The SQL is in `sql/phase3_traceability/00..05_*.sql` (`staging.p3_*` views, `dwh.dim_facility/dim_vehicle/dim_device`, the facts `dwh.fact_p3_*`, and the views `mart.p3_*`). It reuses the conformed `dim_medicine` (SCD2 limits effective at each event date) and extends `dim_date`.
- Each micro-batch first appends new 03/04/07 landing files through `db.load_raw_file`. It then diffs `audit.raw_ingest_manifest` against `audit.p3_processed_files` to find the touched event dates (written to `audit.p3_pending_dates`). Only those dates are rebuilt: delete + insert, and the parquet in `warehouse/partitions/p3_*/SnapshotDate=*` is rewritten in COPY chunks of 31 days to bound memory. The watermark is committed only after the `P3_DQ_*` error checks pass. A run with nothing new is a ~10 s no-op. Incremental runs give results hash-identical to `--full-rebuild`.
- Dynamic range validation tests each reading against every medicine it exposes. A zone logger covers the lots on hand in its zone that day; a lot in zone n is covered by logger `((n-1) mod 2)+1` of its storage class. A transit logger covers its shipment's lines. Zone readings count for 180 min, spread over 3 hourly rows.
- Schedule: `PHARMA_P3_SCHEDULE` (default `*/5 * * * *`; `*/1` up to `*/5`, or `none`). The DAG is created paused and skips itself while the SDI or P2 DAG is running.

### Data Oversampling Layer (`scripts/oversample_pharma_data.py`)
- Each window is the 3 calendar months after the latest event in history (baseline plus earlier batches): `refresh_1` = 2026-01..03 and `refresh_2` = 2026-04..06. The staging DQ gates reject dates after 2026-12-31.
- Records are clones of real template rows with their time offsets kept, cascading 01 SCD2 prices → 02 MOs → 03 lines → 04 one lot per arriving line (simulated daily with the lots still open) → 05 sales via FEFO pharmacy deliveries → 06 demand series → 07 IoT. Keys continue the source sequences. 32 validation checks run against history plus the batch before anything is written. The same seed gives byte-identical gzip files, which the raw manifest relies on.
- The generator refuses to land batches while the M2 / P2 single-day deltas exist, because both target January 2026 and their keys would collide. The P2 DAG reads `data/oversampled/` through its own `OVERSAMPLE_DIR` constant.

### Concurrency constraint
DuckDB allows one writer at a time, so both DAGs set `max_active_tasks=1` / `max_active_runs=1`, and Docker sets `MAX_ACTIVE_TASKS_PER_DAG=1`. Don't run the two DAGs, `scripts/query.py`, or other DuckDB connections against the live warehouse file at the same time. When triggering dual-refresh demos, let Airflow sit idle between triggers.

## Milestone 4 data engineering layer
- `etl/ods.py` loads landing files into Postgres (`pharma_ods`, schema `ods`) and replays new IoT files as a stream; `etl/observability.py` publishes the Power BI tables (schema `bi`) and the metrics (schema `ops`). Neither imports Airflow.
- Flow: `pharma_data_oversampling` (manual) -> `pharma_ingestion_file_watcher` (every 5 min) -> `pharma_master_pipeline` -> the three mart DAGs in order -> `bi` tables, storage and query metrics, SLA log.
- The mart DAGs have no schedule of their own except the traceability micro-batch, whose scheduled runs skip themselves while the master pipeline runs.
- A generated batch counts as landed only when `data/oversampled/refresh_N_manifest.json` exists (the generator writes it last). Copy the manifest together with the batch files.
- Power BI Desktop connects to `localhost:5433`, database `pharma_ods`, schemas `bi` and `ops`.
- `python scripts/verify_p3_independent.py` recomputes the Phase 3 KPIs from the raw CSVs with pandas.
