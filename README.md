# Pharma Supply Chain Data Warehouse and BI

Intelligent Data Architectures course project by **Aabeerah Iqbal (29080)** and **Mahnoor Mughal (29166)**.

Domain: a pharmaceutical supply chain. Seven source systems (master data, manufacturing, manufacturer
deliveries, warehouse stock, pharmacy sales, hospital demand and IoT cold-chain sensors) are loaded into a
Postgres staging layer, modelled into three DuckDB data marts by Apache Airflow, and analysed in nine
Power BI dashboards. The whole pipeline runs automatically when new data arrives.

## Deliverables

| Milestone | Deliverable | Where |
|---|---|---|
| **1. Sales and demand mart (SDI)** | DWH design workbook | [`milestone_1/excel/DWH_Template_Milestone1_SDI_DataMart.xlsx`](milestone_1/excel/DWH_Template_Milestone1_SDI_DataMart.xlsx) |
| | Requirement map, EDA, star schema | [`milestone_1/README.md`](milestone_1/README.md), [`milestone_1/docs/`](milestone_1/docs) |
| | Demo video | [`milestone_1/ida_demo_vid.mp4`](milestone_1/ida_demo_vid.mp4) |
| **2. SDI pipeline with BI and refreshing** | Excel workbook and report | [`milestone_2/`](milestone_2) |
| | Demo video | [`milestone_2/Milestone.2.SDI.BI.Video.mp4`](milestone_2/Milestone.2.SDI.BI.Video.mp4) |
| **3. Inventory and expiry mart (IER)** | DWH and BI workbooks, report, video (original submission) | [`milestone_3/`](milestone_3) |
| | Corrected resubmission: workbooks, report, dashboard | [`milestone_3/resubmission/`](milestone_3/resubmission) |
| **4. Traceability and cold chain mart (TCC) + data engineering** | Phase 3 DWH workbook | [`milestone_4/Milestone.4.TCC.DWH.Excel.xlsx`](milestone_4/Milestone.4.TCC.DWH.Excel.xlsx) |
| | Phase 3 BI workbook (incl. data engineering monitoring) | [`milestone_4/Milestone.4.TCC.BI.Excel.xlsx`](milestone_4/Milestone.4.TCC.BI.Excel.xlsx) |
| | Report: assumptions and the story of every dashboard | [`milestone_4/Milestone.4.Report.pdf`](milestone_4/Milestone.4.Report.pdf) ([Word](milestone_4/Milestone.4.Report.docx)) |
| | Power BI project (9 dashboards) | [`powerbi/PharmaColdChain.pbip`](powerbi/PharmaColdChain.pbip) |
| | Demo video | _link to be added_ |
| **Oversampling** | Methodology report | [`docs/Data_Oversampling_Methodology_Report.pdf`](docs/Data_Oversampling_Methodology_Report.pdf) |

The Phase 1, 2 and 3 analysis workbooks produced by the pipeline are in [`exports/`](exports)
(`Phase1_SDI_Mart.xlsx`, `Phase2_Inventory_Expiry_Mart.xlsx`, `Phase3_Traceability_ColdChain_Mart.xlsx`).

## Architecture

```
 data/raw/*.csv.gz            7 source extracts (2023-2025)
 data/oversampled/*.csv.gz    synthetic refreshes (2026), made by pharma_data_oversampling
        |
        |  pharma_ingestion_file_watcher   (every 5 minutes, SHA-256 file manifest)
        |     batch files  -> COPY into Postgres staging
        |     IoT refreshes -> streamed at ~400 events/s, validated, bad records rejected
        v
 Postgres  ods.*   staging (operational data store)      ops.*  load, stream, storage, query and SLA logs
        |
        |  pharma_master_pipeline   (started by the watcher)
        |     sensor -> sales mart -> inventory mart -> traceability mart -> Power BI tables -> metrics -> SLA log
        v
 DuckDB   warehouse/pharma_sdi.duckdb    raw -> staging -> dimensions -> facts -> mart views (3 data marts)
          warehouse/partitions/          Parquet partitions (inventory snapshot, hourly thermal exposure)
        |
        v
 Postgres  bi.*    tables published for Power BI  ->  powerbi/PharmaColdChain.pbip (9 dashboards)
```

### Data marts

| Phase | Mart | Main facts | DAG |
|---|---|---|---|
| 1 | Sales and demand intelligence | `fact_pharmacy_sales`, `fact_hospital_demand`, `fact_inventory_snapshot` | `pharma_sdi_data_mart` |
| 2 | Inventory and expiry risk | `fact_manufacturing`, `fact_manufacturer_delivery`, `fact_inventory_snapshot` (partitioned) | `pharma_inventory_expiry_mart` |
| 3 | End-to-end traceability and cold chain | `fact_p3_thermal_exposure_hourly`, `fact_p3_excursion_event`, `fact_p3_shipment_trace` | `pharma_traceability_coldchain_mart` |

The marts share the Date, Medicine (SCD Type 2) and Warehouse dimensions, so together they form a fact
constellation. The bus matrix is in the Phase 3 DWH workbook.

### Airflow DAGs

| DAG | When it runs | What it does |
|---|---|---|
| `pharma_ingestion_file_watcher` | Every 5 minutes | Finds new or changed files, loads them into Postgres staging (batch or stream), starts the master pipeline |
| `pharma_master_pipeline` | Started by the watcher | Runs the three marts in order, publishes the Power BI tables, measures storage, times dashboard queries, logs each stage against its time limit |
| `pharma_sdi_data_mart` | Started by the master pipeline | Phase 1 mart |
| `pharma_inventory_expiry_mart` | Started by the master pipeline | Phase 2 mart |
| `pharma_traceability_coldchain_mart` | Every 5 minutes and by the master pipeline | Phase 3 micro-batch: rebuilds only the days touched by new readings |
| `pharma_data_oversampling` | By hand | Generates the next synthetic refresh (`refresh_1` to `refresh_4`) for all seven sources |

DuckDB allows one writer at a time, so the marts never run in parallel: the master pipeline runs them in
turn and scheduled Phase 3 runs skip themselves while it is running. Most tasks retry once.

## Run it

Requirements: Docker Desktop and, for the dashboards, Power BI Desktop on Windows.

```bash
git clone <this repo> && cd ida_project
# Linux only: echo "AIRFLOW_UID=$(id -u)" > .env
docker compose up -d --build
```

1. Open Airflow at <http://localhost:8081> and log in with `admin` / `admin`.
2. Turn on **`pharma_ingestion_file_watcher`**. Within 5 minutes it loads the source files into Postgres and
   starts **`pharma_master_pipeline`**, which builds all three marts (about 10 minutes on a laptop).
3. Open `powerbi/PharmaColdChain.pbip` in Power BI Desktop and click **Refresh**. When asked, sign in to the
   PostgreSQL database `localhost:5433;pharma_ods` with the database user and password set in
   `docker-compose.yaml` (local defaults), and accept the unencrypted connection (the database is on your own machine).

To stop: `docker compose stop`. Do not use `docker compose down -v`: it deletes the Postgres volume and all loaded data.

### Show the dashboards changing with new data (demo)

1. In Airflow, trigger **`pharma_data_oversampling`**. It writes the next quarter of data for all seven sources
   to `data/oversampled/`.
2. Within 5 minutes the file watcher picks up the new files: batch sources are copied into staging and the
   IoT readings are streamed. It then starts the master pipeline.
3. When `pharma_master_pipeline` is green, click **Refresh** in Power BI. The business dashboards show the new
   months, the streaming and batch dashboards show the new loads, and Pipeline Health shows the new run.

## Dashboards

All nine pages share one layout: navigation sidebar, filter bar with drill-down filters, five headline cards
with a status line against target, charts that drill on click, and a Key insights panel that follows the filters.

| Group | Dashboard | Question it answers |
|---|---|---|
| Business | Sales and demand | Are hospitals getting the medicine they need, and which channel earns the money? |
| | Inventory and expiry | Where is stock missing, where is there too much, and what will expire first? |
| | Cold chain | When and where do storage conditions leave the allowed range, and is medicine affected? |
| | Carriers and traceability | Which carriers deliver on time and in full, at what cost, and where did each batch go? |
| Data engineering | Batch ingestion | How long does each source file take to load, and does every load succeed? |
| | Streaming ingestion | Is the live sensor stream stable, fast and clean? |
| | Storage and staging | What is stored, how big is it, and is the full date range covered? |
| | Query performance | Which dashboard query is slow, and do any fail? |
| | Pipeline health | Did every step finish on time, and do all data quality checks pass? |

Drill-down: filters open level by level (year -> quarter -> month, disease category -> therapeutic class ->
medicine, region -> warehouse); charts drill on click; tables and heatmaps expand with **+**. In Power BI
Desktop, hold **Ctrl** and click the sidebar buttons to switch pages.

## Checks and tests

| Script | What it proves |
|---|---|
| `python scripts/verify_p3_independent.py` | Recomputes the Phase 3 figures from the raw files in pandas and compares them with the pipeline at every refresh |
| `python scripts/verify_p2_independent.py` | Same for the Phase 2 inventory mart |
| `python scripts/verify_oversampling_refresh.py` | The synthetic refreshes are valid and load cleanly |
| `python scripts/verify_p2_dual_refresh.py`, `scripts/verify_m2_dual_refresh.py` | Baseline plus two refreshes run end to end on a temporary database |
| `python tests/test_scd2_dim_medicine.py` | SCD Type 2 history on Dim_Medicine |
| `python tests/test_p2_reconcile.py` | The Phase 2 reconciliation gates catch injected errors |

Every mart also runs data quality checks inside Airflow (83 in total); a failed "error" check stops the mart
before its results are published. Results are in `audit.dq_results` and on the Pipeline Health dashboard.

## Oversampling

The base data covers 2023-2025. `pharma_data_oversampling` creates later quarters (2026 onwards) for all seven
sources by learning the patterns of the base data, so the pipeline can be refreshed in the demo. This data is
synthetic and is described as such in the reports; the method is described in
[`docs/Data_Oversampling_Methodology_Report.pdf`](docs/Data_Oversampling_Methodology_Report.pdf).

The Phase 1 DAG also has an optional `oversample_factor` parameter: it writes a bootstrap-resampled copy of the
sales fact to the `sandbox` schema and computes bootstrap confidence intervals for the KPIs. Copying rows adds no
information (totals grow, percentages stay the same), so the dashboards always read the real facts.

## Repository map

```
dags/                        Airflow DAGs (file watcher, master pipeline, oversampling, three marts)
etl/                         Python: config, DuckDB runner and DQ engine, Postgres staging and streaming (ods.py),
                             monitoring and Power BI publishing (observability.py), Phase 3 helpers
sql/00_setup ... 07_*        Phase 1 SQL: setup, raw, staging, dimensions, facts, query layer, quality, oversampling
sql/phase2_inventory/        Phase 2 SQL (dimensions and facts, partitions, marts, reconciliation)
sql/phase3_traceability/     Phase 3 SQL (staging, dimensions, facts, quality checks, marts)
data/raw/                    the 7 source extracts (.csv.gz)
data/oversampled/            synthetic refreshes and their manifests
warehouse/                   DuckDB file and Parquet partitions (rebuilt by the DAGs, not in git)
powerbi/                     Power BI project (report and semantic model)
exports/                     CSV and Excel outputs of the marts from the last run
dashboard/                   earlier HTML dashboards (Milestones 2 and 3)
scripts/                     data generation, verification and helper scripts
tests/                       unit tests
milestone_1 ... milestone_4/ submitted deliverables for each milestone
docs/                        oversampling methodology report
```

## Assumptions

All project assumptions (data, definitions and the targets used on the dashboards) are listed in section 8 of
the [Milestone 4 report](milestone_4/Milestone.4.Report.pdf).
