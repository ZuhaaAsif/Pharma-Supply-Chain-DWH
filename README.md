# Pharma Cold-Chain DWH + BI — Phase 1 (SDI mart) + Phase 2 (Inventory, Expiry & Replenishment mart)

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

**Phase 2** adds the **Inventory, Expiry & Replenishment (IER) data mart** (DuckDB schema `inv`) from
`02_manufacturing`, `03_manufacturer_delivery` and `04_warehouse`, sharing the conformed `dim_medicine` (SCD-2) and
`dim_date` with the SDI mart. Two new DAGs (`ier_inventory_pipeline`, `ier_bi_refresh`) are started by Airflow assets
after every ingestion, publish to a Postgres serving layer (`bi_inv.*`), and four Grafana dashboards answer:
stockout vs overstock against SKU-level thresholds, a 30/60/90-day near-expiry risk matrix with financial value at
risk, and a FEFO compliance score per warehouse. The mart and dashboards were refreshed twice
(base = history through Jun 2026 → refresh 1 = 2026Q3 → refresh 2 = 2026Q4), with one manual trigger per refresh.

## 📦 Phase 2 deliverables — Inventory, Expiry & Replenishment (due 5 Dec 2026)

| Deliverable | Location |
|---|---|
| Project report (PDF, LaTeX) | [`deliverables/Milestone.1.IER.Report.pdf`](deliverables/Milestone.1.IER.Report.pdf) · source: [`docs/report_latex_ier/`](docs/report_latex_ier/) |
| Excel workbook | [`deliverables/Milestone.1.IER.Excel.xlsx`](deliverables/Milestone.1.IER.Excel.xlsx) · generator: [`scripts/build_ier_excel.py`](scripts/build_ier_excel.py) |
| Demo video (≤5 min, mart + dashboards refreshed twice) | [`deliverables/Milestone.1.IER.Video.mp4`](deliverables/Milestone.1.IER.Video.mp4) · script: [`docs/VIDEO_SCRIPT_P2.md`](docs/VIDEO_SCRIPT_P2.md) |
| Mart code | `pipeline/inventory/` (`transform.py`, `catalog.py`, `publish.py`), `sql/04_inventory_mart_ddl.sql`, `sql/05_bi_inventory_postgres.sql` |
| DAGs | `dags/ier_inventory_pipeline_dag.py`, `dags/ier_bi_refresh_dag.py` (+ refresh ids 3/4 in `sdi_oversampling`) |
| Dashboards | `grafana/ier_dashboards/` (generator `scripts/build_grafana_ier_dashboards.py`) — Grafana folder *IER Business Intelligence* |
| Refresh evidence | screenshots after each stage: [`docs/dashboards/p2/`](docs/dashboards/p2/) (`base/`, `r1/`, `r2/`) · run logs: [`docs/evidence/p2/`](docs/evidence/p2/) |

![Phase 2 star schema](docs/diagrams/p2_star_schema.png)

![Phase 2 refresh chain](docs/diagrams/p2_refresh_flow.png)

**Phase 2 demo** (stack up, Phase 1 already loaded): `python scripts/run_demo_p2.py` — base backfill, then
`sdi_oversampling` with `{"refresh_id": 3}` and `{"refresh_id": 4}`; screenshots + evidence are captured after each
stage. Then `python scripts/build_ier_excel.py` and `python scripts/video/build_video_m2.py --phase2`.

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
