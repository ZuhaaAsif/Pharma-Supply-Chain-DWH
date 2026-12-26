# Deliverables — Pharma Cold-Chain DWH + BI

Intelligent Data Architectures, Fall 2026 · Zuhaa Asif (29169), Kashaf Saleem (29175)

Every milestone has the same three files: **Report (PDF)**, **Excel workbook** and **demo Video (MP4)**.
The file names follow the instructor's labels; folders are numbered in submission order.

| # | Phase / milestone | Due | Report | Excel | Video |
|---|---|---|---|---|---|
| 0 | **Data oversampling layer** (generation method + statistics, all refreshes) | — | [Oversampling.Data.Generation.Report.pdf](00_Oversampling_Report/Oversampling.Data.Generation.Report.pdf) | — | — |
| 1 | **Phase 1 SDI — Milestone 1** (pipeline up to the query layer) | 11 Nov 2026 | [Milestone.1.SDI.DWH.Report.pdf](01_Phase1_SDI_Sales_Demand/Milestone1_DWH/Milestone.1.SDI.DWH.Report.pdf) | [Milestone.1.SDI.DWH.Excel.xlsx](01_Phase1_SDI_Sales_Demand/Milestone1_DWH/Milestone.1.SDI.DWH.Excel.xlsx) | [Milestone.1.SDI.DWH.Video.mp4](01_Phase1_SDI_Sales_Demand/Milestone1_DWH/Milestone.1.SDI.DWH.Video.mp4) |
| 2 | **Phase 1 SDI — Milestone 2** (BI layer, refreshed twice) | 25 Nov 2026 | [Milestone.2.SDI.BI.Report.pdf](01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Report.pdf) | [Milestone.2.SDI.BI.Excel.xlsx](01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Excel.xlsx) | [Milestone.2.SDI.BI.Video.mp4](01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Video.mp4) |
| 3 | **Phase 2 IER** — Inventory, Expiry & Replenishment mart | 5 Dec 2026 | [Milestone.3.IER.Report.pdf](02_Phase2_IER_Inventory_Expiry_Replenishment/Milestone.3.IER.Report.pdf) | [Milestone.3.IER.Excel.xlsx](02_Phase2_IER_Inventory_Expiry_Replenishment/Milestone.3.IER.Excel.xlsx) | [Milestone.3.IER.Video.mp4](02_Phase2_IER_Inventory_Expiry_Replenishment/Milestone.3.IER.Video.mp4) |
| 4 | **Phase 3 TRC** — End-to-End Traceability & Cold-Chain mart | 14 Dec 2026 | [Milestone.4.TRC.Report.pdf](03_Phase3_TRC_Traceability_ColdChain/Milestone.4.TRC.Report.pdf) | [Milestone.4.TRC.Excel.xlsx](03_Phase3_TRC_Traceability_ColdChain/Milestone.4.TRC.Excel.xlsx) | [Milestone.4.TRC.Video.mp4](03_Phase3_TRC_Traceability_ColdChain/Milestone.4.TRC.Video.mp4) |
| 5 | **Phase 4 CON (bonus)** — Enterprise Fact Constellation, 360° Inventory Intelligence, master workflow + SLA, 24/7 simulator | — | [Milestone.5.CON.Report.pdf](04_Phase4_CON_Enterprise_Constellation/Milestone.5.CON.Report.pdf) | [Milestone.5.CON.Excel.xlsx](04_Phase4_CON_Enterprise_Constellation/Milestone.5.CON.Excel.xlsx) | [Milestone.5.CON.Video.mp4](04_Phase4_CON_Enterprise_Constellation/Milestone.5.CON.Video.mp4) |

```
deliverables/
├── 00_Oversampling_Report/
├── 01_Phase1_SDI_Sales_Demand/
│   ├── Milestone1_DWH/
│   └── Milestone2_BI/
├── 02_Phase2_IER_Inventory_Expiry_Replenishment/
├── 03_Phase3_TRC_Traceability_ColdChain/
└── 04_Phase4_CON_Enterprise_Constellation/
```

Where the rest lives (full map in the [main README](../README.md#-repository-map)): Airflow DAGs `dags/` · pipeline code
`pipeline/` · SQL `sql/` · Grafana dashboards `grafana/` · generated data + data dictionaries `data/oversampled/` ·
report LaTeX sources `docs/report_latex_*` · screenshots `docs/dashboards/<phase>/<stage>/` · run evidence `docs/evidence/` ·
video narration `docs/video_scripts/` · builders for reports / Excel / dashboards / videos `scripts/<kind>/`.
