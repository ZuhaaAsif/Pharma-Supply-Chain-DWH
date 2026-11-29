# Pharma Cold-Chain DWH + BI — Phase 1: Sales & Demand Intelligence (SDI) Mart

**Intelligent Data Architectures · Fall 2026 · Phase 1 complete: Milestone 1 (pipeline up to the query layer) + Milestone 2 (BI layer, dashboards refreshed twice)**

An automated data-engineering pipeline, orchestrated by **Apache Airflow 3**, that oversamples the 7-file
pharmaceutical supply-chain dataset, ingests it through a **FastAPI ingestion API** + Python **file watcher**,
stages it in **PostgreSQL** (bronze ODS → validated silver staging), models the **SDI data mart** as a star schema
in **DuckDB** (SCD-2, junk, role-playing and degenerate dimensions, two fact tables, summary tables), and serves a
timed **OLAP query layer**. Every layer emits metrics that drive four **Grafana** data-engineering dashboards.

**Milestone 2** adds the business-intelligence layer: after every mart refresh the `sdi_bi_refresh` DAG publishes the
gold tables into a Postgres **BI serving layer** (`bi.*`, one atomic transaction, reconciled against the mart), and four
**Grafana BI dashboards** (overview + A/B/C) re-render automatically. The DWH and the dashboards were refreshed twice
(base 2023-2025 → refresh 1 = 2026Q1 → refresh 2 = 2026Q2) with only the oversampling DAG triggered by hand.

## 👥 Group members

| # | Name | Roll number |
|---|------|-------------|
| 1 | Zuhaa Asif | 29169 |
| 2 | Kashaf Saleem | 29175 |

Repository: https://github.com/ZuhaaAsif/Pharma-Supply-Chain-DWH

## 📦 Milestone 2 deliverables — SDI BI

| Deliverable | Location |
|---|---|
| Project report (PDF, ≤5 pages, LaTeX) | [`deliverables/Milestone.1.SDI.BI.Report.pdf`](deliverables/Milestone.1.SDI.BI.Report.pdf) · source: [`docs/report_latex_bi/`](docs/report_latex_bi/) |
| Excel workbook | [`deliverables/Milestone.1.SDI.BI.Excel.xlsx`](deliverables/Milestone.1.SDI.BI.Excel.xlsx) |
| Demo video (≤5 min, DWH + dashboards refreshed twice) | [`deliverables/Milestone.2.SDI.BI.Video.mp4`](deliverables/Milestone.2.SDI.BI.Video.mp4) · script: [`docs/VIDEO_SCRIPT_M2.md`](docs/VIDEO_SCRIPT_M2.md) |
| BI code | `dags/sdi_bi_refresh_dag.py`, `pipeline/bi/publish.py`, `sql/03_bi_postgres.sql`, `grafana/bi_dashboards/`, `scripts/build_grafana_bi_dashboards.py` |
| Refresh evidence | dashboard screenshots after each refresh: [`docs/dashboards/m2/`](docs/dashboards/m2/) (`base/`, `r1/`, `r2/`) · run logs: [`docs/evidence/m2/`](docs/evidence/m2/) |

## 📦 Milestone 1 deliverables (in this repo)

| Deliverable | Location |
|---|---|
| Project report (PDF, ≤5 pages) | [`deliverables/Milestone.1.SDI.DWH.Report.pdf`](deliverables/Milestone.1.SDI.DWH.Report.pdf) · generator: [`scripts/build_report.py`](scripts/build_report.py) |
| Excel workbook | [`deliverables/Milestone.1.SDI.DWH.Excel.xlsx`](deliverables/Milestone.1.SDI.DWH.Excel.xlsx) |
| Demo video (≤5 min) | [`deliverables/Milestone.1.SDI.DWH.Video.mp4`](deliverables/Milestone.1.SDI.DWH.Video.mp4) |
| All code (Airflow DAGs, pipeline package, SQL, Grafana) | `dags/`, `pipeline/`, `sql/`, `grafana/`, `scripts/` |
| Oversampled data + data dictionary | [`data/oversampled/`](data/oversampled/) · [`DATA_DICTIONARY.md`](data/oversampled/DATA_DICTIONARY.md) |

## 🏗️ Architecture

![Airflow pipeline](docs/diagrams/airflow_pipeline.png)

| Layer | Implementation |
|---|---|
| Oversampling | `pipeline/oversampling/generator.py` — seasonal temporal bootstrap, growth scaling, lineage re-keying, rule re-derivation, SCD-2 price seed, fault injection · DAG `sdi_oversampling` |
| Ingestion (batch) | Landing zone → `LandingZoneWatcher` (stable-size + SHA-256 de-dup) → `POST /ingest/batch` → `ods.raw_*` (COPY) · DAG `sdi_batch_pipeline` |
| Ingestion (stream) | IoT replayed in 500-event micro-batches → `POST /ingest/stream/iot` → `staging.stg_iot` · DAG `sdi_stream_ingest` |
| Storage & staging | Postgres `ods` (bronze, raw text) → `staging` (silver, typed) via SQL rules R1–R8, rejects in `staging.rejects` |
| Dimensional model | DuckDB `mart` — `fact_sales`, `fact_hospital_demand`, SCD-2 `dim_medicine`, role-playing `dim_date`, junk dims, aggregates; incremental by watermark |
| Query layer | `pipeline/query/catalog.py` — 15 widget queries (+ ROLLUP, CUBE, slice/dice, PIVOT, drill-across, SCD-2 audit), timed baseline vs optimized |
| Observability | `ops.*` tables → Grafana dashboards in `grafana/dashboards/` (previews in `docs/dashboards/`) |
| **BI serving layer (M2)** | `pipeline/bi/publish.py` — DuckDB gold → Postgres `bi.*` in one transaction, reconciled to the mart; `bi.refresh_log` / `bi.kpi_history` keep every refresh · DAG `sdi_bi_refresh` (scheduled by the `MART_ASSET` the batch DAG emits) |
| **BI dashboards (M2)** | Grafana folder *SDI Business Intelligence*: 0 Overview & refresh history · A Hospital forecast vs actual & unfulfilled demand · B Channel revenue split & gross margin · C Fast vs slow-moving cold-chain medicines — filters for time, channel, region, category, therapeutic class, cold chain; refresh annotations; auto-refresh 30 s |

![Milestone 2 refresh chain](docs/diagrams/m2_bi_flow.png)

![Star schema](docs/diagrams/star_schema.png)

## 🚀 Run it (docker — recommended)

```bash
cp .env.example .env                      # on Linux also set AIRFLOW_UID=$(id -u)
# put the 7 instructor CSVs in data/raw/   (not committed: 05_pharmacy_sales_data.csv is 218 MB > GitHub limit)
python scripts/repair_raw_hospital_demand.py   # only if your copy of 06_*.csv was opened/saved in Excel (no-op otherwise)
docker compose up -d --build              # first build takes a few minutes
```
* Airflow → http://localhost:8080 · Ingestion API docs → http://localhost:8000/docs · Grafana → http://localhost:3000 (admin/admin; home = BI overview)

**One command for the whole Milestone 2 demo** (base load + 2 refreshes, screenshots after each stage, evidence export):
```bash
pip install -r requirements.txt playwright openpyxl   # host side: screenshots use your installed Chrome
python scripts/run_demo_m2.py
python scripts/build_bi_excel.py                      # -> deliverables/Milestone.1.SDI.BI.Excel.xlsx
```

Then, in this order (the demo in the video):
1. **Base load:** `cp data/raw/*.csv data/landing/` → trigger `sdi_batch_pipeline` (or wait ≤30 min).
2. **Refresh 1:** trigger `sdi_oversampling` with conf `{"refresh_id": 1}` → it publishes files and the
   `sdi_batch_pipeline` + `sdi_stream_ingest` DAGs start automatically (Airflow Assets).
3. **Refresh 2:** same with `{"refresh_id": 2}`.
4. Watch the Grafana dashboards change after each step: `sdi_bi_refresh` starts on its own after every mart refresh
   and the BI dashboards poll every 30 s.

Optional event-driven watcher: `docker compose --profile watcher up -d file-watcher`.

## 🧪 Run it without docker

```bash
pip install -r requirements.txt "apache-airflow==3.1.8"
export SDI_PG_DSN=postgresql://pharma:pharma@localhost:5432/pharma_dwh PYTHONPATH=$PWD
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags
airflow db migrate && airflow pools set duckdb_mart 1 "DuckDB single writer"
uvicorn pipeline.ingestion.api:app --port 8000 &
./scripts/demo_local.sh                   # base + refresh 1 + refresh 2 + fault drill + dashboard previews
pytest -q tests
```

## 📁 Repository layout

```
dags/                      Airflow DAGs (declarative; logic lives in pipeline/) - 4 DAGs incl. sdi_bi_refresh
pipeline/
  config.py, schemas.py    sources, refresh plan, frozen data contract
  oversampling/            data generator
  ingestion/               API, file watcher, stream simulator, ODS loader, DDL
  staging/validate.py      bronze -> silver validation (R1-R8)
  mart/transform.py        silver -> gold star schema (SCD2, junk, facts, aggregates)
  query/                   OLAP catalog + timed runner
  monitoring/storage.py    storage & coverage metrics
  bi/publish.py            mart -> Postgres bi.* serving layer, reconciliation, BI query stats (M2)
sql/                       Postgres bootstrap, DuckDB mart DDL, BI serving-layer DDL
grafana/                   provisioning + 4 DE dashboards (dashboards/) + 4 BI dashboards (bi_dashboards/)
data/oversampled/          generated refreshes + data dictionary (committed)
docs/                      diagrams, dashboard screenshots (m2/base|r1|r2), run evidence, report LaTeX source
deliverables/              M1 + M2 reports (PDF), Excel workbooks, demo videos
```
