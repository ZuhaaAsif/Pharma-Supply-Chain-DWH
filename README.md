# Pharma Cold-Chain DWH + BI

**Intelligent Data Architectures · Fall 2026** · Zuhaa Asif (29169) · Kashaf Saleem (29175) ·
<https://github.com/ZuhaaAsif/Pharma-Supply-Chain-DWH>

**Status:** Phases 1–3 complete (SDI, IER and TRC marts, each refreshed twice) · Phase 4 bonus (enterprise fact
constellation) complete, refreshed twice.

## 🧭 Start here (for the grader)

1. **Every graded file is in [`deliverables/`](deliverables/)** — one numbered folder per milestone, files named with the
   instructor's labels (`Milestone.N.XXX.Report.pdf`, `.Excel.xlsx`, `.Video.mp4`). Index: [`deliverables/README.md`](deliverables/README.md).
2. **Each report explains its phase** (design, dashboards, the two refreshes, assumptions). The video shows the same thing running.
3. **Code / dashboards / evidence** for a phase: see the phase's section below, or the [repository map](#-repository-map).

| # | Milestone | Report | Excel | Video | Grafana folder | Main DAGs |
|---|---|---|---|---|---|---|
| 0 | Data oversampling layer | [PDF](deliverables/00_Oversampling_Report/Oversampling.Data.Generation.Report.pdf) | — | — | — | `sdi_oversampling` |
| 1 | Phase 1 SDI · DWH | [PDF](deliverables/01_Phase1_SDI_Sales_Demand/Milestone1_DWH/Milestone.1.SDI.DWH.Report.pdf) | [xlsx](deliverables/01_Phase1_SDI_Sales_Demand/Milestone1_DWH/Milestone.1.SDI.DWH.Excel.xlsx) | [mp4](deliverables/01_Phase1_SDI_Sales_Demand/Milestone1_DWH/Milestone.1.SDI.DWH.Video.mp4) | *SDI Data Engineering* | `sdi_batch_pipeline`, `sdi_stream_ingest` |
| 2 | Phase 1 SDI · BI | [PDF](deliverables/01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Report.pdf) | [xlsx](deliverables/01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Excel.xlsx) | [mp4](deliverables/01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Video.mp4) | *SDI Business Intelligence* | `sdi_bi_refresh` |
| 3 | Phase 2 IER | [PDF](deliverables/02_Phase2_IER_Inventory_Expiry_Replenishment/Milestone.3.IER.Report.pdf) | [xlsx](deliverables/02_Phase2_IER_Inventory_Expiry_Replenishment/Milestone.3.IER.Excel.xlsx) | [mp4](deliverables/02_Phase2_IER_Inventory_Expiry_Replenishment/Milestone.3.IER.Video.mp4) | *IER Business Intelligence* | `ier_inventory_pipeline`, `ier_bi_refresh` |
| 4 | Phase 3 TRC | [PDF](deliverables/03_Phase3_TRC_Traceability_ColdChain/Milestone.4.TRC.Report.pdf) | [xlsx](deliverables/03_Phase3_TRC_Traceability_ColdChain/Milestone.4.TRC.Excel.xlsx) | [mp4](deliverables/03_Phase3_TRC_Traceability_ColdChain/Milestone.4.TRC.Video.mp4) | *TRC Business Intelligence* | `trc_telemetry_microbatch`, `trc_traceability_pipeline`, `trc_bi_refresh` |
| 5 | Phase 4 CON (bonus) | [PDF](deliverables/04_Phase4_CON_Enterprise_Constellation/Milestone.5.CON.Report.pdf) | [xlsx](deliverables/04_Phase4_CON_Enterprise_Constellation/Milestone.5.CON.Excel.xlsx) | [mp4](deliverables/04_Phase4_CON_Enterprise_Constellation/Milestone.5.CON.Video.mp4) | *CON Enterprise 360* | `master_constellation`, `con_realtime_simulator` |

Project brief: [`docs/project_plan/Pharma_Cold_Chain_DWH_BI_Project_Plan.docx`](docs/project_plan/Pharma_Cold_Chain_DWH_BI_Project_Plan.docx).

## 🗺️ Repository map

```
deliverables/            ← GRADED FILES: reports (PDF), Excel workbooks, demo videos, one folder per milestone
│
├─ code ──────────────────────────────────────────────────────────────────────────────────────────────
dags/                    Airflow 3 DAGs (thin; logic lives in pipeline/) - 12 DAGs: sdi_*, ier_*, trc_*, master_constellation, con_*
pipeline/                Python package used by the DAGs
  oversampling/            data generator (all 8 refreshes)
  ingestion/               FastAPI ingestion API, landing-zone file watcher, stream simulator, ODS loader
  staging/                 bronze -> silver validation rules (R1-R8)
  mart/                    Phase 1 SDI star schema (DuckDB schema mart)
  inventory/               Phase 2 IER mart (inv) + bi_inv publish
  traceability/            Phase 3 TRC speed layer + mart (trc) + bi_trc publish
  constellation/           Phase 4 enterprise fact constellation (con) + replenishment engine + bi_con publish
  orchestration/sla.py     Phase 4 deadline alerts, task SLAs, retry policy
  simulation/realtime.py   Phase 4 multi-threaded 24/7 real-time simulator
  bi/  query/  monitoring/ SDI BI publish, OLAP query catalog + timed runner, storage metrics
sql/                     DDL, numbered in build order (01 Postgres init ... 10 bi_con serving layer)
grafana/                 provisioning + dashboard JSON: dashboards/ (DE), bi_ / ier_ / trc_ / con_dashboards/, assets/ (pixel art)
tests/                   pytest: pipeline, inventory, traceability
docker-compose.yml, Dockerfile, docker/   the whole stack (Postgres, Airflow, API, Grafana)
│
├─ tooling ───────────────────────────────────────────────────────────────────────────────────────────
scripts/
  dashboards/              Grafana dashboard generators, pixel art, screenshot capture, panel-query smoke test
  reports/                 LaTeX report numbers / figures / diagrams (one builder per phase)
  excel/                   Excel workbook builders (one per milestone)
  video/                   narrated demo-video builder + narration text per phase
  demo/                    one-command demos per phase (base + 2 refreshes) and evidence export
  data/                    schema inference, data dictionary, raw-file repair
  maintenance/             rebuild DuckDB marts, roll back a refresh
│
├─ data + documentation ──────────────────────────────────────────────────────────────────────────────
data/oversampled/        8 generated refreshes (refresh_01 ... refresh_08) + data dictionaries (raw instructor CSVs not committed)
docs/
  project_plan/            the course project brief
  report_latex_*/          LaTeX sources of each report (bi = M2, ier = P2, trc = P3, con = P4, oversampling)
  diagrams/                architecture, star schemas, refresh flows (m2_, p2_, p3_, p4_)
  dashboards/              real Grafana / Airflow screenshots per phase and stage (m1, m2, p2, p3, p4 / base, r1, r2)
  evidence/                panel query results + run logs exported after each refresh (m2, p2, p3)
  video_scripts/           narration scripts of the demo videos
```

## 📖 Project overview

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

**Phase 3** adds the **End-to-End Traceability & Cold-Chain Performance (TRC) data mart** (DuckDB schema `trc`) from
`03_manufacturer_delivery`, `04_warehouse` and `07_iot_streaming`, on the conformed dimensions of Phases 1–2, plus a
**speed layer**: `trc_telemetry_microbatch` runs **every 2 minutes**, validates every sensor reading against the limits
of the medicine it protects (dynamic range validation), keeps per-logger state between micro-batches, upserts **hourly
thermal exposure** and opens/closes **excursion episodes** in Postgres `trc_live` — the live Grafana heatmaps read it
directly. `trc_traceability_pipeline` (started when both the inventory mart and the speed layer are new) builds four facts
(reading, hourly exposure, excursion episode, shipment traceability) and reconciles speed layer = batch layer;
`trc_bi_refresh` publishes `bi_trc.*`. Dashboards: live temperature & humidity excursion heatmaps (warehouse zones and
in-transit vehicles), carrier OTIF & freight cost efficiency, end-to-end traceability. Refreshed twice
(base = history through Dec 2026 → refresh 1 = 2027Q1 → refresh 2 = 2027Q2) with one manual trigger per refresh.

**Phase 4 (bonus)** unifies the three marts in an **Enterprise Fact Constellation** (DuckDB schema `con`, published to
`bi_con.*`): a weekly inventory position at the common warehouse × medicine × week grain, a FEFO lot-expiry forecast, a
per-refresh **replenishment plan** (ABC service levels, safety stock / ROP / order-up-to, transfers, prioritised actions —
*the answer to the inventory problem*) and a monthly enterprise KPI summary. One **master DAG** (`master_constellation`)
triggers the refresh, waits on **cross-mart sensors**, builds, reconciles, times the multi-fact query layer (≈6× faster
than drilling across) and publishes, under **SLA monitoring** (Airflow 3 deadline alerts + per-task SLAs) and a shared
**retry policy**. A **multi-threaded 24/7 real-time simulator** (`con_realtime_simulator`: a clock thread + 5 producer
threads) replays a quarter through the landing zone and the streaming API. Dashboards: **360-Degree Inventory
Intelligence** and **Unified DE Observability** (retro pixel art, coral / aqua; the banner follows the plan's mood).
Refreshed twice (base plan = 2027Q2 → refresh 1 = 2027Q3 via the real-time simulator → refresh 2 = 2027Q4 as a batch).

## 📦 Deliverables by phase (details)

### Data oversampling layer — report (data generation methodology + statistics)

[`deliverables/00_Oversampling_Report/Oversampling.Data.Generation.Report.pdf`](deliverables/00_Oversampling_Report/Oversampling.Data.Generation.Report.pdf) (2 pages) ·
source: [`docs/report_latex_oversampling/`](docs/report_latex_oversampling/) · tables regenerated from every
`data/oversampled/refresh_*/generation_stats.json` by `python scripts/reports/build_oversampling_report_numbers.py`.

### Phase 1 · Milestone 1 — SDI data warehouse (due 11 Nov 2026)

| Deliverable | Location |
|---|---|
| Project report (PDF, ≤5 pages) | [`deliverables/01_Phase1_SDI_Sales_Demand/Milestone1_DWH/Milestone.1.SDI.DWH.Report.pdf`](deliverables/01_Phase1_SDI_Sales_Demand/Milestone1_DWH/Milestone.1.SDI.DWH.Report.pdf) · generator: [`scripts/reports/build_report.py`](scripts/reports/build_report.py) |
| Excel workbook | [`deliverables/01_Phase1_SDI_Sales_Demand/Milestone1_DWH/Milestone.1.SDI.DWH.Excel.xlsx`](deliverables/01_Phase1_SDI_Sales_Demand/Milestone1_DWH/Milestone.1.SDI.DWH.Excel.xlsx) |
| Demo video (≤5 min) | [`deliverables/01_Phase1_SDI_Sales_Demand/Milestone1_DWH/Milestone.1.SDI.DWH.Video.mp4`](deliverables/01_Phase1_SDI_Sales_Demand/Milestone1_DWH/Milestone.1.SDI.DWH.Video.mp4) |
| All code (Airflow DAGs, pipeline package, SQL, Grafana) | `dags/`, `pipeline/`, `sql/`, `grafana/`, `scripts/` |
| Oversampled data + data dictionary | [`data/oversampled/`](data/oversampled/) · [`DATA_DICTIONARY.md`](data/oversampled/DATA_DICTIONARY.md) |

### Phase 1 · Milestone 2 — SDI business intelligence (due 25 Nov 2026)

| Deliverable | Location |
|---|---|
| Project report (PDF, ≤5 pages, LaTeX) | [`deliverables/01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Report.pdf`](deliverables/01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Report.pdf) · source: [`docs/report_latex_bi/`](docs/report_latex_bi/) |
| Excel workbook | [`deliverables/01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Excel.xlsx`](deliverables/01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Excel.xlsx) |
| Demo video (≤5 min, DWH + dashboards refreshed twice) | [`deliverables/01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Video.mp4`](deliverables/01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Video.mp4) · narration: [`scripts/video/narration_m2.py`](scripts/video/narration_m2.py) |
| BI code | `dags/sdi_bi_refresh_dag.py`, `pipeline/bi/publish.py`, `sql/03_bi_postgres.sql`, `grafana/bi_dashboards/`, `scripts/dashboards/build_grafana_bi_dashboards.py` |
| Refresh evidence | dashboard screenshots after each refresh: [`docs/dashboards/m2/`](docs/dashboards/m2/) (`base/`, `r1/`, `r2/`) · run logs: [`docs/evidence/m2/`](docs/evidence/m2/) |

### Phase 2 · Milestone 3 — Inventory, Expiry & Replenishment (due 5 Dec 2026)

| Deliverable | Location |
|---|---|
| Project report (PDF, LaTeX) | [`deliverables/02_Phase2_IER_Inventory_Expiry_Replenishment/Milestone.3.IER.Report.pdf`](deliverables/02_Phase2_IER_Inventory_Expiry_Replenishment/Milestone.3.IER.Report.pdf) · source: [`docs/report_latex_ier/`](docs/report_latex_ier/) |
| Excel workbook | [`deliverables/02_Phase2_IER_Inventory_Expiry_Replenishment/Milestone.3.IER.Excel.xlsx`](deliverables/02_Phase2_IER_Inventory_Expiry_Replenishment/Milestone.3.IER.Excel.xlsx) · generator: [`scripts/excel/build_ier_excel.py`](scripts/excel/build_ier_excel.py) |
| Demo video (≤5 min, mart + dashboards refreshed twice) | [`deliverables/02_Phase2_IER_Inventory_Expiry_Replenishment/Milestone.3.IER.Video.mp4`](deliverables/02_Phase2_IER_Inventory_Expiry_Replenishment/Milestone.3.IER.Video.mp4) · script: [`docs/video_scripts/VIDEO_SCRIPT_P2.md`](docs/video_scripts/VIDEO_SCRIPT_P2.md) |
| Mart code | `pipeline/inventory/` (`transform.py`, `catalog.py`, `publish.py`), `sql/04_inventory_mart_ddl.sql`, `sql/05_bi_inventory_postgres.sql` |
| DAGs | `dags/ier_inventory_pipeline_dag.py`, `dags/ier_bi_refresh_dag.py` (+ refresh ids 3/4 in `sdi_oversampling`) |
| Dashboards | `grafana/ier_dashboards/` (generator `scripts/dashboards/build_grafana_ier_dashboards.py`) — Grafana folder *IER Business Intelligence* |
| Refresh evidence | screenshots after each stage: [`docs/dashboards/p2/`](docs/dashboards/p2/) (`base/`, `r1/`, `r2/`) · run logs: [`docs/evidence/p2/`](docs/evidence/p2/) |

![Phase 2 star schema](docs/diagrams/p2_star_schema.png)

![Phase 2 refresh chain](docs/diagrams/p2_refresh_flow.png)

**Phase 2 demo** (stack up, Phase 1 already loaded): `python scripts/demo/run_demo_p2.py` — base backfill, then
`sdi_oversampling` with `{"refresh_id": 3}` and `{"refresh_id": 4}`; screenshots + evidence are captured after each
stage. Then `python scripts/excel/build_ier_excel.py` and `python scripts/video/build_video_m2.py --phase2`.

### Phase 3 · Milestone 4 — End-to-End Traceability & Cold-Chain (due 14 Dec 2026)

| Deliverable | Location |
|---|---|
| Project report (PDF, 5 pages, LaTeX) | [`deliverables/03_Phase3_TRC_Traceability_ColdChain/Milestone.4.TRC.Report.pdf`](deliverables/03_Phase3_TRC_Traceability_ColdChain/Milestone.4.TRC.Report.pdf) · source: [`docs/report_latex_trc/`](docs/report_latex_trc/) (numbers: `scripts/reports/build_trc_report_numbers.py`, figures: `scripts/reports/build_trc_report_figures.py`) |
| Excel workbook | [`deliverables/03_Phase3_TRC_Traceability_ColdChain/Milestone.4.TRC.Excel.xlsx`](deliverables/03_Phase3_TRC_Traceability_ColdChain/Milestone.4.TRC.Excel.xlsx) · generator: [`scripts/excel/build_trc_excel.py`](scripts/excel/build_trc_excel.py) |
| Demo video (≤5 min) | [`deliverables/03_Phase3_TRC_Traceability_ColdChain/Milestone.4.TRC.Video.mp4`](deliverables/03_Phase3_TRC_Traceability_ColdChain/Milestone.4.TRC.Video.mp4) · script: [`docs/video_scripts/VIDEO_SCRIPT_P3.md`](docs/video_scripts/VIDEO_SCRIPT_P3.md) · `python scripts/video/build_video_m2.py --phase3` (own voice: `recordings/p3/1.m4a … 14.m4a`) |
| Speed layer + mart code | `pipeline/traceability/` (`stream.py`, `transform.py`, `catalog.py`, `publish.py`), `sql/06_trc_live_postgres.sql`, `sql/07_traceability_mart_ddl.sql`, `sql/08_bi_traceability_postgres.sql` |
| DAGs | `dags/trc_telemetry_microbatch_dag.py` (every 2 min), `dags/trc_traceability_pipeline_dag.py`, `dags/trc_bi_refresh_dag.py` (+ refresh ids 5/6 and IoT generator v2 in `sdi_oversampling`) |
| Dashboards | `grafana/trc_dashboards/` (generator `scripts/dashboards/build_grafana_trc_dashboards.py`) — Grafana folder *TRC Business Intelligence*; Phase-3 panels added to the DE streaming / storage / query dashboards |
| Refresh evidence | panel query results + run logs after each stage: [`docs/evidence/p3/`](docs/evidence/p3/) (`base/`, `r1/`, `r2/`) · Grafana screenshots: `docs/dashboards/p3/<stage>/` (from `run_demo_p3.py`) · previews: [`docs/dashboards/p3/preview/`](docs/dashboards/p3/preview/) |
| Oversampled data | [`data/oversampled/refresh_05_2027Q1`](data/oversampled/refresh_05_2027Q1), [`refresh_06_2027Q2`](data/oversampled/refresh_06_2027Q2) · [`DATA_DICTIONARY_REFRESHES_3-6.md`](data/oversampled/DATA_DICTIONARY_REFRESHES_3-6.md) (incl. injected cold-chain scenarios) |
| Tests | `pytest -q tests/test_traceability.py` (severity, episodes across micro-batches, grain, reconciliation, 100 % recall on injected scenarios) |

![Phase 3 refresh chain](docs/diagrams/p3_refresh_flow.png)

![Phase 3 star schema](docs/diagrams/p3_star_schema.png)

**Phase 3 demo** (stack up, Phases 1–2 already loaded): `python scripts/demo/run_demo_p3.py` — speed-layer backfill + mart
(base), then `sdi_oversampling` with `{"refresh_id": 5}` and `{"refresh_id": 6}`; panel results, evidence and screenshots
are captured after each stage. Then `python scripts/reports/build_trc_report_numbers.py`, `python scripts/reports/build_trc_report_figures.py`,
`python scripts/excel/build_trc_excel.py` and `python scripts/video/build_video_m2.py --phase3`.
`python scripts/dashboards/run_panel_queries.py --dir grafana/<folder>` runs every Grafana panel's SQL without Grafana (smoke test).

### Phase 4 · Milestone 5 (bonus) — Enterprise Fact Constellation & 360° Inventory Intelligence

| Deliverable | Location |
|---|---|
| Project report (PDF, LaTeX) | [`deliverables/04_Phase4_CON_Enterprise_Constellation/Milestone.5.CON.Report.pdf`](deliverables/04_Phase4_CON_Enterprise_Constellation/Milestone.5.CON.Report.pdf) · source: [`docs/report_latex_con/`](docs/report_latex_con/) (numbers: `scripts/reports/build_con_report_numbers.py`, figures cropped from the real screenshots: `scripts/reports/build_con_report_figures.py r2`) |
| Excel workbook | [`deliverables/04_Phase4_CON_Enterprise_Constellation/Milestone.5.CON.Excel.xlsx`](deliverables/04_Phase4_CON_Enterprise_Constellation/Milestone.5.CON.Excel.xlsx) · generator: [`scripts/excel/build_con_excel.py`](scripts/excel/build_con_excel.py) |
| Demo video (≤5 min) | [`deliverables/04_Phase4_CON_Enterprise_Constellation/Milestone.5.CON.Video.mp4`](deliverables/04_Phase4_CON_Enterprise_Constellation/Milestone.5.CON.Video.mp4) · script: [`docs/video_scripts/VIDEO_SCRIPT_P4.md`](docs/video_scripts/VIDEO_SCRIPT_P4.md) · `python scripts/video/build_video_m2.py --phase4` (own voice: `recordings/p4/1.m4a … 15.m4a`) |
| Constellation code | `pipeline/constellation/` (`transform.py` constellation + replenishment engine, `catalog.py` baseline vs optimised multi-fact queries, `publish.py`), `pipeline/orchestration/sla.py` (deadlines, task SLAs, retry policy), `pipeline/simulation/realtime.py` (multi-threaded simulator) |
| DAGs | `dags/master_constellation_dag.py` (master workflow + cross-mart sensors), `dags/con_realtime_simulator_dag.py`, `dags/con_sla_fire_drill_dag.py` (proves the deadline-alert path); refresh ids 7/8 in `sdi_oversampling` |
| Dashboards | `grafana/con_dashboards/` (generator `scripts/dashboards/build_grafana_con_dashboards.py`, pixel art `scripts/dashboards/build_pixel_art.py` → `grafana/assets/phase4/`) — Grafana folder *CON Enterprise 360* |
| Refresh evidence | Grafana + Airflow screenshots after each stage: [`docs/dashboards/p4/`](docs/dashboards/p4/) (`base/`, `r1/`, `r2/`; `python scripts/dashboards/capture_screens.py <stage> --phase 4`) |
| Oversampled data | [`data/oversampled/refresh_07_2027Q3`](data/oversampled/refresh_07_2027Q3), [`refresh_08_2027Q4`](data/oversampled/refresh_08_2027Q4) |

![Phase 4 constellation](docs/diagrams/p4_constellation.png)

![Phase 4 master workflow](docs/diagrams/p4_master_workflow.png)

**Phase 4 run** (stack up, Phases 1–3 loaded; `AIRFLOW_FERNET_KEY` set in `.env` — deadline callbacks are encrypted, so
all Airflow containers must share one key): trigger `master_constellation` with `{"refresh_id": 7, "mode": "realtime"}`
(simulator) or `{"refresh_id": 8, "mode": "batch"}` (oversampling). Everything downstream — the three marts, the
constellation, `bi_con` and both dashboards — refreshes from that one trigger. SLA demo: trigger `con_sla_fire_drill`.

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
python scripts/data/repair_raw_hospital_demand.py   # only if your copy of 06_*.csv was opened/saved in Excel (no-op otherwise)
docker compose up -d --build              # first build takes a few minutes
```
* Airflow → http://localhost:8080 · Ingestion API docs → http://localhost:8000/docs · Grafana → http://localhost:3000 (admin/admin; home = BI overview)

**One command for the whole Milestone 2 demo** (base load + 2 refreshes, screenshots after each stage, evidence export):
```bash
pip install -r requirements.txt playwright openpyxl   # host side: screenshots use your installed Chrome
python scripts/demo/run_demo_m2.py
python scripts/excel/build_bi_excel.py                      # -> deliverables/01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Excel.xlsx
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
./scripts/demo/demo_local.sh                   # base + refresh 1 + refresh 2 + fault drill + dashboard previews
pytest -q tests
```
