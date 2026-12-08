# Pharma Supply Chain — Sales & Demand Intelligence (SDI) Data Mart

Data warehouse course project. Domain: **pharmaceutical supply chain**. Business process: **sales and demand analysis**
(pharmacy sales vs. hospital demand vs. warehouse inventory).

| Milestone | Deliverable | Where |
|---|---|---|
| **Milestone 1 — SDI data mart** | Completed DWH design workbook | [`milestone_1/excel/DWH_Template_Milestone1_SDI_DataMart.xlsx`](milestone_1/excel/DWH_Template_Milestone1_SDI_DataMart.xlsx) |
| | Airflow pipeline up to the query layer | [`dags/pharma_sdi_data_mart_dag.py`](dags/pharma_sdi_data_mart_dag.py) + [`sql/`](sql) 
Start with **[`milestone_1/README.md`](milestone_1/README.md)**: it maps every requirement to a file.

---

## Architecture

```
 data/raw/*.csv.gz  (7 OLTP extracts, 934,448 rows)
        │  extract_raw        copy as text into schema raw (no type guessing, GTIN leading zeros kept)
        ▼
   raw.*  ──► staging         clean + type (Transform.OLTP sheet) ──► staging data-quality gates
        ▼
   stg.*  ──► dimensions      10 dimensions, persistent surrogate keys, -1 "Unknown" members,
        │                     SCD Type 2 on medicine prices, SCD Type 1 elsewhere, 2 junk dimensions
        ▼
   dwh.*  ──► facts           FactPharmacySales (transaction), FactHospitalDemand (monthly snapshot),
        │                     FactInventorySnapshot (daily snapshot) ──► reconciliation / FK checks
        ▼
  mart.*  ──► query layer     q1, q2, q3 (the 3 dimensional queries), kpi_monthly, what_if_base,
        │                     kpi_confidence_intervals (bootstrap), optional oversampling (sandbox.*)
        ▼


Warehouse engine: **DuckDB** (one file, `warehouse/pharma_sdi.duckdb`, ≈100 MB, rebuilt by the DAG).
Orchestration: **Apache Airflow 2.10.5**. A full run takes about 1.5 minutes.

![Star schema](milestone_1/docs/star_schema.png)

## Run it

### Option A — Docker (Windows, macOS, Linux)

```bash
git clone <this repo> && cd pharma-sdi-data-mart
# Linux only: echo "AIRFLOW_UID=$(id -u)" > .env
docker compose up --build
```

The Compose setup bind-mounts only the directories used by the DAGs instead of
the entire Windows checkout, avoiding mounts for repository metadata,
documentation, and unrelated assets. Airflow task logs use a shared Docker
volume, and provider/plugin loading is lazy to reduce startup work on
resource-constrained Docker Desktop/WSL2 systems.

1. Open <http://localhost:8080> and log in with `admin` / `admin`.
2. Turn on the DAG **`pharma_sdi_data_mart`**. It runs once straight away; or press ▶ *Trigger DAG*.
3. When every task is green, open `dashboard/index.html` in a browser, or query the warehouse:
   `python scripts/query.py q1` (shortcuts: `q1 q2 q3 kpi whatif ci dq`).

### Option B — without Docker (Linux / macOS / WSL, Python 3.12)

```bash
bash scripts/run_local.sh        # installs Airflow 2.10.5 in .venv and runs the whole DAG once
bash scripts/run_local.sh 2      # same, plus a 2x oversampled sales table in the sandbox schema
```

### Test

```bash
python tests/test_scd2_dim_medicine.py   # proves SCD Type 2 history on DimMedicine
```

## DAG parameters

| Param | Default | What it does |
|---|---|---|
| `oversample_factor` | `1` (off) | `> 1` writes `sandbox.fact_pharmacy_sales_oversampled`, a bootstrap-resampled copy of the sales fact that is *factor* times larger. The real facts are never touched. |
| `bootstrap_replicates` | `200` | Number of resamples behind the 95 % confidence intervals in `mart.kpi_confidence_intervals`. |
| `seed` | `0.42` | Random seed (DuckDB `setseed`, between 0 and 1). |

Trigger with parameters from the UI (*Trigger DAG w/ config*) or `airflow dags trigger pharma_sdi_data_mart -c '{"oversample_factor": 2}'`.

### Oversampling and resampling: what they do and do not do

**Formal.** Oversampling draws *n · k* rows with replacement from the *n* sales transactions (bootstrap oversampling).
Each KPI's *expected* value is unchanged for ratios (margin %, shares, averages), and multiplied by *k* for sums
(revenue, packs). The confidence intervals instead use a **Poisson bootstrap**: each transaction gets weight
*w ~ Poisson(1)* in each of *B* replicates, and the 95 % interval is the 2.5th–97.5th percentile of the *B* recomputed KPIs.

**In plain words.** Copying rows at random does not add information. The new rows are repeats of sales we already
have, so totals just grow (2× rows = 2× revenue) and percentages stay the same. That is why the oversampled table
lives in its own `sandbox` schema and the dashboard reads the real facts. The step that *does* make results more trustworthy is resampling to
measure precision: re-draw the sales many times and see how much each figure moves. For this dataset, yearly net sales per
disease category move by only about ±1–2 %, and gross margin by about ±0.05 percentage points.
`sandbox.v_oversample_check` shows the disease mix is preserved after oversampling.

## Repository map

```
dags/pharma_sdi_data_mart_dag.py   Airflow DAG (30 tasks in 5 task groups)
etl/                               Python helpers: config, DuckDB runner + DQ engine, exporter
sql/00_setup                       schemas, audit tables, cleaning macros
sql/02_staging                     raw -> stg (cleaning and typing)
sql/03_dimensions                  10 dimensions (SCD1 / SCD2 / junk / generated date)
sql/04_facts                       3 fact tables
sql/05_query_layer                 mart views: q1-q4, KPIs, what-if
sql/06_quality                     data-quality checks (staging and star schema)
sql/07_oversampling                bootstrap confidence intervals + optional oversampling
data/raw/                          the 7 source files (.csv.gz, read directly by DuckDB)
exports/                           query-layer outputs as CSV (from the last run)
dashboard/                         template.html + index.html (demo page) + data.json
data/incremental/                  optional CSV delta batches, unioned with data/raw on load
milestone_1/                       Excel workbook, docs, EDA, demo script, screenshots
scripts/                           run_local.sh, query.py, simulate_refresh_batch.py, verify_m2_dual_refresh.py
tests/                             SCD2 test
```

## Milestone 2: repeatable dual refresh

The DAG loads the original compressed extracts and unions matching files from
`data/incremental/`. The delta generator writes only its four named `.csv` files;
it never changes any source `.csv.gz` or workbook.

Run the baseline and incremental refreshes with Airflow idle between triggers:

```bash
# Optional clean start: remove the generator's delta files and prior audit rows.
python scripts/simulate_refresh_batch.py --reset --clear-history

# Start Docker Airflow, then trigger and wait for this baseline run to succeed.
docker compose up -d --build
docker compose exec airflow-scheduler airflow dags trigger --run-id m2-refresh-1 pharma_sdi_data_mart

# Generate the deterministic January 2026 delta batch, then trigger refresh #2.
python scripts/simulate_refresh_batch.py --apply
docker compose exec airflow-scheduler airflow dags trigger --run-id m2-refresh-2 pharma_sdi_data_mart
```

After the second run completes, serve the dashboard directory over HTTP so
**Refresh Data** and **Auto-Poll (15s)** can fetch the latest `data.json`:

```bash
python -m http.server 8000 --directory dashboard
```

Open <http://127.0.0.1:8000>. The generated `dashboard/index.html` also keeps
its most recent dataset embedded, so it remains usable offline with `file://`.
`audit.refresh_history` keeps both Airflow runs; `python scripts/simulate_refresh_batch.py
--reset --clear-history` prepares another clean demonstration. To run the
isolated end-to-end verification without touching the live warehouse or exports:

```bash
python scripts/verify_m2_dual_refresh.py
```

The verifier uses a temporary DuckDB database and publishes its verified
dashboard snapshot plus the new Q4 CSV; it does not change the live warehouse,
raw sources, or the pre-existing export CSVs.

### Phase 2: inventory and expiry dashboard

The Phase 2 inventory DAG exports its marts and audit history to
`dashboard/inventory_data.json`, then compiles the embedded offline snapshot
as `dashboard/inventory.html`. Both dashboards link to each other in the top
navigation. To use **Refresh Data** and optional auto-polling, serve the
dashboard directory over HTTP; opening the compiled page with `file://` uses
its embedded snapshot.

Run the end-to-end Phase 2 baseline/incremental gate with
`python scripts/verify_p2_dual_refresh.py`. To remove the generated incremental
batch and clear Phase 2 refresh history afterward, run
`python -m scripts.simulate_p2_refresh_batch --reset --clear-history`.
