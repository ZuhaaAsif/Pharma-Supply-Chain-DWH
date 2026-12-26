"""
Builds the Phase-2 workbook (deliverables/02_Phase2_IER_Inventory_Expiry_Replenishment/Milestone.3.IER.Excel.xlsx) from the live BI serving layer (Postgres
bi_inv.*), ops.query_log and the DuckDB inventory mart, after the base load + 2 refreshes. Scores, shares, deltas
and suggested order quantities are Excel FORMULAS over the exported rows, so every number can be audited.

    python scripts/excel/build_ier_excel.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import psycopg2
from openpyxl import Workbook
from openpyxl.chart import BarChart, LineChart, Reference
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.table import Table, TableStyleInfo

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from pipeline import config  # noqa: E402
from pipeline.db import duck  # noqa: E402

OUT = ROOT / "deliverables" / "02_Phase2_IER_Inventory_Expiry_Replenishment" / "Milestone.3.IER.Excel.xlsx"
PG = psycopg2.connect(config.PG_DSN, options="-c timezone=UTC")
F = "Arial"
HDR, KPI_FILL = PatternFill("solid", fgColor="1F3A5F"), PatternFill("solid", fgColor="F3F2EE")
FORMULA_FILL = PatternFill("solid", fgColor="E8EEF6")
BOX = Border(*(Side(style="thin", color="D0D0D0"),) * 4)
STATUSES = ["Stockout", "Below safety", "Reorder", "Healthy", "Overstock", "On hold"]


def pg(sql: str) -> pd.DataFrame:
    with PG.cursor() as cur:
        cur.execute(sql)
        return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])


def title(ws, text, sub=None):
    ws["A1"] = text
    ws["A1"].font = Font(name=F, size=14, bold=True, color="1F3A5F")
    if sub:
        ws["A2"] = sub
        ws["A2"].font = Font(name=F, size=9, italic=True, color="555555")


def clean(v):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    if hasattr(v, "item"):
        v = v.item()
    if isinstance(v, pd.Timestamp):
        v = v.to_pydatetime()
    if getattr(v, "tzinfo", None) is not None:
        v = v.replace(tzinfo=None)
    if v.__class__.__name__ == "Decimal":
        v = float(v)
    return v


def table(ws, df: pd.DataFrame, r0: int, c0: int = 1, name=None, fmt=None, widths=None, freeze=True) -> int:
    for j, col in enumerate(df.columns):
        c = ws.cell(row=r0, column=c0 + j, value=str(col))
        c.font, c.fill, c.border = Font(name=F, bold=True, color="FFFFFF", size=10), HDR, BOX
        c.alignment = Alignment(wrap_text=True, vertical="center")
    for i, row in enumerate(df.itertuples(index=False), start=1):
        for j, v in enumerate(row):
            c = ws.cell(row=r0 + i, column=c0 + j, value=clean(v))
            c.font, c.border = Font(name=F, size=10), BOX
            if fmt and df.columns[j] in fmt:
                c.number_format = fmt[df.columns[j]]
    last = r0 + len(df)
    if name and len(df):
        t = Table(displayName=name, ref=f"{L(c0)}{r0}:{L(c0 + len(df.columns) - 1)}{last}")
        t.tableStyleInfo = TableStyleInfo(name="TableStyleLight9", showRowStripes=True)
        ws.add_table(t)
    for j, col in enumerate(df.columns):
        w = (widths or {}).get(col) or min(48, max(11, len(str(col)) + 2,
                                                  int(df[col].astype(str).str.len().quantile(0.9)) + 2 if len(df) else 11))
        ws.column_dimensions[L(c0 + j)].width = w
    if freeze:
        ws.freeze_panes = ws.cell(row=r0 + 1, column=c0)
    return last


def formula_col(ws, r0: int, r1: int, col: int, header: str, f, fmt="0.00"):
    h = ws.cell(row=r0, column=col, value=header)
    h.font, h.fill, h.border = Font(name=F, bold=True, color="FFFFFF", size=10), HDR, BOX
    h.alignment = Alignment(wrap_text=True)
    for r in range(r0 + 1, r1 + 1):
        c = ws.cell(row=r, column=col, value=f(r))
        c.number_format, c.fill, c.border, c.font = fmt, FORMULA_FILL, BOX, Font(name=F, size=10)
    ws.column_dimensions[L(col)].width = max(14, len(header) + 2)


def L(c: int) -> str:
    return get_column_letter(c)


def chart(ws, kind, title_, r0, r1, cats_col, data_cols, anchor, y_title="", stacked=False, w=22, h=9):
    ch = BarChart() if kind == "bar" else LineChart()
    if kind == "bar":
        ch.type = "col"
        if stacked:
            ch.grouping, ch.overlap = "stacked", 100
    ch.title, ch.y_axis.title, ch.width, ch.height = title_, y_title, w, h
    for c in data_cols:
        ch.add_data(Reference(ws, min_col=c, min_row=r0, max_row=r1), titles_from_data=True)
    ch.set_categories(Reference(ws, min_col=cats_col, min_row=r0 + 1, max_row=r1))
    ws.add_chart(ch, anchor)


wb = Workbook()
log = pg("SELECT * FROM bi_inv.refresh_log ORDER BY refresh_no")
asof = [str(d) for d in log.data_through]
LBL = {0: "Base", 1: "Refresh 1", 2: "Refresh 2"}

# =============================================================== README
ws = wb.active
ws.title = "README"
title(ws, "Phase 2 — Inventory, Expiry & Replenishment (IER) data mart + BI, refreshed twice",
      "Pharma Cold-Chain DWH + BI · Intelligent Data Architectures, Fall 2026 · Zuhaa Asif (29169), Kashaf Saleem (29175)")
rows = [
    ("Scope", "Phase 2: inventory mart (DuckDB schema inv) built from 02_manufacturing, 03_manufacturer_delivery and "
              "04_warehouse (+ conformed dim_medicine / dim_date of Phase 1), published by Airflow (ier_bi_refresh) to Postgres "
              "bi_inv and shown in 4 Grafana dashboards. Base load = all history through Jun 2026; refresh 1 = 2026Q3; refresh 2 = 2026Q4."),
    ("Numbers", f"Exported from the live serving layer after {len(log)} publishes (snapshot days: {', '.join(asof)}). "
                "Blue-shaded cells are Excel formulas over the exported rows."),
    ("", ""),
    ("Sheet", "What it shows"),
    ("Refresh_Log", "One row per publish: newest batch, new snapshot window, fact row counts, publish time (bi_inv.refresh_log)"),
    ("KPI_by_Refresh", "Headline KPIs frozen at each publish (bi_inv.kpi_history) + formula deltas + chart"),
    ("A_Status_by_Refresh", "Dashboard A: SKU x warehouse pairs per stock status on each refresh's snapshot day, per warehouse (formula shares)"),
    ("A_Weekly_Status", "Dashboard A: weekly average pairs per status, whole history + chart"),
    ("A_Replenishment", "Dashboard A: latest-day SKUs below the reorder point; suggested order = MAX(max level - available, 0) (formula)"),
    ("B_Expiry_Matrix", "Dashboard B: warehouse x days-to-expiry band, packs and value on the latest snapshot day (formula totals)"),
    ("B_Expiring_Lots", "Dashboard B: lots closest to expiry, with batch, plant and customer minimum shelf-life check"),
    ("B_Expired_Quarterly", "Dashboard B: packs written off as expired / damaged per quarter + value at risk + chart"),
    ("C_FEFO_Warehouse", "Dashboard C: WMS-reported vs strict FEFO score per warehouse and data period (formulas)"),
    ("C_FEFO_Monthly", "Dashboard C: monthly FEFO scores, all warehouses + chart"),
    ("Mart_Rows", "Fact rows per batch label in the DuckDB inventory mart (proof of append-only refreshes)"),
    ("Partitions", "inv.etl_partition_log: one row per SnapshotDate month partition loaded, with its load time"),
    ("Query_Perf", "Phase-2 query catalog: median baseline (fact scan) vs optimized (aggregate) ms, speed-up formula"),
    ("Dashboard_Catalog", "Every IER dashboard panel: type, title and the SQL it runs"),
    ("Assumptions", "Definitions and assumptions behind every metric"),
]
for i, (a, b) in enumerate(rows, start=4):
    ws.cell(row=i, column=1, value=a).font = Font(name=F, bold=True, size=10)
    ws.cell(row=i, column=2, value=b).font = Font(name=F, size=10)
    ws.cell(row=i, column=2).alignment = Alignment(wrap_text=True, vertical="top")
for c in (1, 2):
    ws.cell(row=7, column=c).fill = HDR
    ws.cell(row=7, column=c).font = Font(name=F, bold=True, color="FFFFFF")
ws.column_dimensions["A"].width, ws.column_dimensions["B"].width = 22, 125

# =============================================================== Refresh_Log
ws = wb.create_sheet("Refresh_Log")
title(ws, "Phase-2 refresh log", "bi_inv.refresh_log — written by Airflow task ier_bi_refresh.publish_bi_inv; 0 = base load")
df = log[["refresh_no", "latest_label", "data_from", "data_through", "snapshot_rows", "shipment_rows", "production_rows",
          "stock_daily_rows", "publish_seconds", "published_at", "dag_run_id"]]
last = table(ws, df, 4, name="RefreshLog", fmt={**{c: "#,##0" for c in ("snapshot_rows", "shipment_rows", "production_rows",
                                                                         "stock_daily_rows")},
                                                "publish_seconds": "0.00", "data_from": "yyyy-mm-dd",
                                                "data_through": "yyyy-mm-dd", "published_at": "yyyy-mm-dd hh:mm"})
formula_col(ws, 4, last, 12, "New lot-day snapshots (formula)", lambda r: f"=E{r}-IF(ROW()=5,0,E{r - 1})", "#,##0")
formula_col(ws, 4, last, 13, "New shipment lines (formula)", lambda r: f"=F{r}-IF(ROW()=5,0,F{r - 1})", "#,##0")

# =============================================================== KPI_by_Refresh
ws = wb.create_sheet("KPI_by_Refresh")
title(ws, "Headline KPIs after each refresh", "bi_inv.kpi_history (frozen at each publish, as of that refresh's last snapshot day). Δ = formulas.")
k = pg("SELECT kpi, segment, refresh_no, value FROM bi_inv.kpi_history")
piv = k.pivot_table(index=["kpi", "segment"], columns="refresh_no", values="value").reset_index()
piv.columns = ["KPI", "Segment"] + [LBL.get(c, f"Refresh {c}") for c in piv.columns[2:]]
piv = piv.sort_values(["Segment", "KPI"], key=lambda s: s.map(lambda v: "" if v == "All" else v) if s.name == "Segment" else s)
last = table(ws, piv, 4, name="KpiByRefresh", fmt={c: "#,##0.00" for c in piv.columns[2:]})
n = len(piv.columns)
for j in range(3, n):
    formula_col(ws, 4, last, n + j - 2, f"Δ {piv.columns[j]} vs {piv.columns[j - 1]}",
                lambda r, j=j: f'=IF(OR({L(j + 1)}{r}="",{L(j)}{r}=""),"",{L(j + 1)}{r}-{L(j)}{r})', "#,##0.00")

# =============================================================== A
ws = wb.create_sheet("A_Status_by_Refresh")
title(ws, "Stock status on each refresh's snapshot day", "bi_inv.stock_daily — pairs = SKU x warehouse; share columns are formulas")
dates = ",".join(f"'{d}'" for d in asof)
st = pg(f"""SELECT snapshot_date, warehouse_name, {", ".join(f"count(*) FILTER (WHERE stock_status = '{s}') AS \"{s}\"" for s in STATUSES)},
                   sum(closing_packs) AS on_hand_packs, round(sum(stock_value_usd)::numeric, 2) AS stock_value_usd
            FROM bi_inv.stock_daily WHERE snapshot_date IN ({dates}) GROUP BY 1, 2 ORDER BY 1, 2""")
last = table(ws, st, 4, name="StatusByRefresh", fmt={"snapshot_date": "yyyy-mm-dd", "on_hand_packs": "#,##0",
                                                      "stock_value_usd": "$#,##0"})
c0 = len(st.columns) + 1
formula_col(ws, 4, last, c0, "Pairs (formula)", lambda r: f"=SUM(C{r}:H{r})", "0")
formula_col(ws, 4, last, c0 + 1, "Stockout + below safety %", lambda r: f"=IF({L(c0)}{r}=0,0,(C{r}+D{r})/{L(c0)}{r})", "0.0%")
formula_col(ws, 4, last, c0 + 2, "Overstock %", lambda r: f"=IF({L(c0)}{r}=0,0,G{r}/{L(c0)}{r})", "0.0%")

ws = wb.create_sheet("A_Weekly_Status")
title(ws, "Weekly average SKU x warehouse pairs per stock status", "bi_inv.stock_daily, whole history (base + 2 refreshes)")
wk = pg(f"""SELECT date_trunc('week', snapshot_date)::date AS week,
                   {", ".join(f"round(count(*) FILTER (WHERE stock_status = '{s}')::numeric / 7, 1) AS \"{s}\"" for s in STATUSES[:5])}
            FROM bi_inv.stock_daily GROUP BY 1 ORDER BY 1""")
last = table(ws, wk, 4, name="WeeklyStatus", fmt={"week": "yyyy-mm-dd"})
chart(ws, "bar", "SKU x warehouse pairs by status (weekly average)", 4, last, 1, range(2, 7), "H4", "pairs", stacked=True, w=30)

ws = wb.create_sheet("A_Replenishment")
title(ws, "Replenishment recommendations (latest snapshot day)",
      "Status below reorder point. Suggested order = MAX(max level - available, 0) is a formula.")
rp = pg("""SELECT warehouse_name, generic_name, therapeutic_class, stock_status, available_packs,
                  round(avg_daily_outbound::numeric, 2) AS outbound_per_day, round(safety_stock_packs) AS safety_stock,
                  round(reorder_point_packs) AS reorder_point, round(max_stock_packs) AS max_level, days_of_cover
           FROM bi_inv.stock_daily WHERE snapshot_date = (SELECT max(snapshot_date) FROM bi_inv.stock_daily)
             AND stock_status IN ('Stockout', 'Below safety', 'Reorder')
           ORDER BY CASE stock_status WHEN 'Stockout' THEN 0 WHEN 'Below safety' THEN 1 ELSE 2 END, days_of_cover NULLS FIRST""")
last = table(ws, rp, 4, name="Replenishment", fmt={"available_packs": "#,##0", "safety_stock": "#,##0", "reorder_point": "#,##0",
                                                   "max_level": "#,##0"})
formula_col(ws, 4, last, 11, "Suggested order packs (formula)", lambda r: f"=MAX(I{r}-E{r},0)", "#,##0")
formula_col(ws, 4, last, 12, "Days to reach reorder point (formula)", lambda r: f'=IF(F{r}=0,"",MAX(H{r}-E{r},0)/F{r})', "0.0")
r = last + 2
ws.cell(row=r, column=1, value="Total suggested packs").font = Font(name=F, bold=True)
c = ws.cell(row=r, column=11, value=f"=SUM(K5:K{last})"); c.number_format, c.fill = "#,##0", KPI_FILL

# =============================================================== B
BANDS = [("<= 30 d", 0, 30), ("31-60 d", 31, 60), ("61-90 d", 61, 90), ("91-180 d", 91, 180), ("181-365 d", 181, 365)]
ws = wb.create_sheet("B_Expiry_Matrix")
title(ws, "Near-expiry risk matrix (latest snapshot day)", "bi_inv.expiry_lots — every lot with stock; totals and shares are formulas")
ex = pg(f"""SELECT warehouse_name,
                   {", ".join(f"coalesce(sum(closing_packs) FILTER (WHERE days_to_expiry BETWEEN {lo} AND {hi}), 0) AS \"{b} packs\"" for b, lo, hi in BANDS)},
                   {", ".join(f"round(coalesce(sum(stock_value_usd) FILTER (WHERE days_to_expiry BETWEEN {lo} AND {hi}), 0)::numeric, 2) AS \"{b} USD\"" for b, lo, hi in BANDS)},
                   sum(closing_packs) AS all_packs, round(sum(stock_value_usd)::numeric, 2) AS all_value_usd
            FROM bi_inv.expiry_lots GROUP BY 1 ORDER BY 1""")
last = table(ws, ex, 4, name="ExpiryMatrix", fmt={**{c: "#,##0" for c in ex.columns if "packs" in c},
                                                  **{c: "$#,##0" for c in ex.columns if "USD" in c or "usd" in c}})
nc = len(ex.columns)
formula_col(ws, 4, last, nc + 1, "Value at risk <= 90 d (formula)", lambda r: f"=SUM(G{r}:I{r})", "$#,##0")
formula_col(ws, 4, last, nc + 2, "Share of value at risk", lambda r: f"=IF({L(nc)}{r}=0,0,{L(nc + 1)}{r}/{L(nc)}{r})", "0.00%")
r = last + 1
ws.cell(row=r, column=1, value="Total").font = Font(name=F, bold=True)
for col in range(2, nc + 2):
    c = ws.cell(row=r, column=col, value=f"=SUM({L(col)}5:{L(col)}{last})")
    c.number_format, c.fill = ("$#,##0" if col > 6 else "#,##0"), KPI_FILL

ws = wb.create_sheet("B_Expiring_Lots")
title(ws, "Lots closest to expiry (latest snapshot day)", "Drill-through: lot -> batch -> plant; below_min = days left < customer minimum")
lots = pg("""SELECT warehouse_lot_id, warehouse_name, zone_type, generic_name, production_batch_id, plant_name, expiry_date,
                    days_to_expiry, band_label, closing_packs, round(stock_value_usd::numeric, 2) AS stock_value_usd, below_min_shelf_life
             FROM bi_inv.expiry_lots ORDER BY days_to_expiry LIMIT 60""")
table(ws, lots, 4, name="ExpiringLots", fmt={"expiry_date": "yyyy-mm-dd", "closing_packs": "#,##0", "stock_value_usd": "$#,##0"})

ws = wb.create_sheet("B_Expired_Quarterly")
title(ws, "What was lost and what was at risk, per quarter", "bi_inv.stock_daily; average daily value expiring within 90 days")
eq = pg("""WITH d AS (SELECT snapshot_date, sum(expired_packs) e, sum(damaged_packs) dmg,
                             sum(exp_30_value_usd + exp_60_value_usd + exp_90_value_usd) v FROM bi_inv.stock_daily GROUP BY 1)
           SELECT to_char(date_trunc('quarter', snapshot_date), 'YYYY "Q"Q') AS quarter, sum(e) AS expired_packs,
                  sum(dmg) AS damaged_packs, round(avg(v)::numeric, 0) AS avg_daily_value_at_risk_usd
           FROM d GROUP BY 1 ORDER BY 1""")
last = table(ws, eq, 4, name="ExpiredQuarterly", fmt={"expired_packs": "#,##0", "damaged_packs": "#,##0",
                                                      "avg_daily_value_at_risk_usd": "$#,##0"})
formula_col(ws, 4, last, 5, "Written off (formula)", lambda r: f"=B{r}+C{r}", "#,##0")
chart(ws, "bar", "Packs written off per quarter", 4, last, 1, [2, 3], "G4", "packs", stacked=True)
chart(ws, "line", "Average daily value expiring within 90 days (USD)", 4, last, 1, [4], "G24", "USD")

# =============================================================== C
ws = wb.create_sheet("C_FEFO_Warehouse")
title(ws, "FEFO compliance score per warehouse and data period",
      "WMS = FEFOComplianceFlag of picked lot-days; strict = derived from the snapshots. Scores and gap are formulas.")
fw = pg(f"""SELECT warehouse_name, CASE WHEN month_start < '2026-07-01' THEN '0 Base (2023 - Jun 2026)'
                                       WHEN month_start < '2026-10-01' THEN '1 Refresh 1 (2026Q3)' ELSE '2 Refresh 2 (2026Q4)' END AS period,
                   sum(pick_lot_days) AS pick_lot_days, sum(flag_compliant_lot_days) AS wms_compliant,
                   sum(strict_violation_lot_days) AS strict_violations
            FROM bi_inv.fefo_monthly GROUP BY 1, 2 ORDER BY 1, 2""")
last = table(ws, fw, 4, name="FefoWarehouse", fmt={c: "#,##0" for c in ("pick_lot_days", "wms_compliant", "strict_violations")})
formula_col(ws, 4, last, 6, "WMS FEFO % (formula)", lambda r: f"=D{r}/C{r}", "0.00%")
formula_col(ws, 4, last, 7, "Strict FEFO % (formula)", lambda r: f"=1-E{r}/C{r}", "0.00%")
formula_col(ws, 4, last, 8, "Gap WMS - strict (pp)", lambda r: f"=(F{r}-G{r})*100", "0.00")

ws = wb.create_sheet("C_FEFO_Monthly")
title(ws, "FEFO score per month, all warehouses", "bi_inv.fefo_monthly; scores are formulas")
fm = pg("""SELECT month_start, sum(pick_lot_days) AS pick_lot_days, sum(flag_compliant_lot_days) AS wms_compliant,
                  sum(strict_violation_lot_days) AS strict_violations FROM bi_inv.fefo_monthly GROUP BY 1 ORDER BY 1""")
last = table(ws, fm, 4, name="FefoMonthly", fmt={"month_start": "yyyy-mm", "pick_lot_days": "#,##0"})
formula_col(ws, 4, last, 5, "WMS FEFO %", lambda r: f"=C{r}/B{r}", "0.00%")
formula_col(ws, 4, last, 6, "Strict FEFO %", lambda r: f"=1-D{r}/B{r}", "0.00%")
chart(ws, "line", "WMS-reported vs strict FEFO per month", 4, last, 1, [5, 6], "H4", "score", w=28)

# =============================================================== mart evidence
with duck(read_only=True) as con:
    mr = con.execute("""SELECT 'fact_inventory_snapshot' AS fact, batch_label, count(*) AS rows FROM inv.fact_inventory_snapshot GROUP BY ALL
                        UNION ALL SELECT 'fact_inbound_shipment', batch_label, count(*) FROM inv.fact_inbound_shipment GROUP BY ALL
                        UNION ALL SELECT 'fact_production_batch', batch_label, count(*) FROM inv.fact_production_batch GROUP BY ALL
                        ORDER BY 1, 2""").df()
    pl = con.execute("""SELECT loaded_at, snapshot_month, batch_labels, rows_loaded, round(duration_s, 3) AS duration_s
                        FROM inv.etl_partition_log ORDER BY loaded_at, snapshot_month""").df()
ws = wb.create_sheet("Mart_Rows")
title(ws, "Inventory mart rows per batch label", "DuckDB inv.* — history is appended by every refresh, never replaced")
last = table(ws, mr, 4, name="MartRows", fmt={"rows": "#,##0"})
r = last + 2
ws.cell(row=r, column=1, value="Total snapshot rows (formula)").font = Font(name=F, bold=True)
c = ws.cell(row=r, column=3, value=f'=SUMIF(A5:A{last},"fact_inventory_snapshot",C5:C{last})'); c.number_format, c.fill = "#,##0", KPI_FILL
ws = wb.create_sheet("Partitions")
title(ws, "Daily snapshot extraction: one row per SnapshotDate-month partition", "inv.etl_partition_log")
table(ws, pl, 4, name="Partitions", fmt={"loaded_at": "yyyy-mm-dd hh:mm:ss", "snapshot_month": "yyyy-mm", "rows_loaded": "#,##0"})

# =============================================================== query perf
ws = wb.create_sheet("Query_Perf")
title(ws, "Phase-2 query layer: baseline (fact scan) vs optimized (aggregate)", "ops.query_log, dashboard LIKE 'IER%' — medians over all runs")
qp = pg("""SELECT query_name, max(widget) AS widget,
                  percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE variant = 'baseline') AS baseline_ms,
                  percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE variant = 'optimized') AS optimized_ms,
                  count(*) AS executions, count(*) FILTER (WHERE status = 'FAILED') AS failed
           FROM ops.query_log WHERE dashboard LIKE 'IER%' GROUP BY 1 ORDER BY 1""")
last = table(ws, qp, 4, name="QueryPerf", fmt={"baseline_ms": "0.00", "optimized_ms": "0.00"}, widths={"widget": 60})
formula_col(ws, 4, last, 7, "Speed-up x (formula)", lambda r: f'=IF(OR(C{r}="",D{r}=""),"",C{r}/D{r})', "0.0")
r = last + 2
for i, (lab, f, fm_) in enumerate([("Executions", f"=SUM(E5:E{last})", "#,##0"),
                                   ("Query error rate", f"=SUM(F5:F{last})/SUM(E5:E{last})", "0.00%")]):
    ws.cell(row=r + i, column=2, value=lab).font = Font(name=F, bold=True)
    c = ws.cell(row=r + i, column=3, value=f); c.number_format, c.fill = fm_, KPI_FILL

# =============================================================== catalog + assumptions
ws = wb.create_sheet("Dashboard_Catalog")
title(ws, "IER dashboard catalog", "Generated from grafana/ier_dashboards/*.json (scripts/dashboards/build_grafana_ier_dashboards.py)")
cat = []
for fjson in sorted((ROOT / "grafana" / "ier_dashboards").glob("*.json")):
    d = json.loads(fjson.read_text())
    for p in d["panels"]:
        if p["type"] != "row":
            cat.append((d["title"], p["type"], p["title"], p["targets"][0]["rawSql"][:400]))
table(ws, pd.DataFrame(cat, columns=["Dashboard", "Panel type", "Panel title", "SQL"]), 4, name="Catalog",
      widths={"Dashboard": 48, "Panel title": 52, "SQL": 110})

ws = wb.create_sheet("Assumptions")
title(ws, "Assumptions and metric definitions (Phase 2)")
assume = [
    ("Grain", "fact_inventory_snapshot = one warehouse lot on one day (04_warehouse_data). Stock levels are semi-additive: summed across lots/warehouses, never across days."),
    ("Demand rate", "avg_daily_outbound = mean of packs shipped out of the warehouse over the trailing 28 days (days without stock count as 0)."),
    ("Days of cover", "available packs / avg_daily_outbound. Quarantined and reserved stock is not available."),
    ("Thresholds", "From the master file per SKU: safety stock = demand x SafetyStockDays; reorder point = demand x (SafetyStockDays + ManufacturingLeadTimeDays); "
                   "max level = demand x (SafetyStockDays + lead time + ReorderReviewCycleDays)."),
    ("Stock status", "Stockout = no available stock while still shipping (28 d); Below safety < safety stock; Reorder < reorder point; Overstock > 2 x max level "
                     "or stock with no outbound for 28 days; On hold = stock only in quarantine, no demand; Inactive (not shown) = no stock, no demand."),
    ("Suggested order", "max level - available, floored at 0 (order-up-to policy). Not rounded to batch size."),
    ("Days to expiry", "BatchExpiryDate - SnapshotDate (recomputed, floored at 0). Bands: Expired, 1-30, 31-60, 61-90, 91-180, 181-365, > 365."),
    ("Financial at-risk value", "closing packs x wholesale price of the SCD-2 medicine version valid on the snapshot day."),
    ("Customer minimum", "Lots with days to expiry < MinimumRemainingShelfLifeDays (master) are flagged: customers will not accept them."),
    ("FEFO, WMS-reported", "Share of picked lot-days with FEFOComplianceFlag = 'Y' in the source WMS."),
    ("FEFO, strict", "A pick from a lot is a violation if another lot of the same SKU in the same warehouse with an EARLIER expiry still had available "
                     "stock at the end of that day. Derived independently from the snapshots; it is stricter than the WMS flag, which is why it is lower."),
    ("Refresh numbering", "Phase 2: 0 = base load (all history through 30 Jun 2026, i.e. instructor data + Phase-1 refreshes); 1 = 2026Q3; 2 = 2026Q4 "
                          "(oversampling refresh_id 3 and 4)."),
    ("History", "Append-only: each refresh adds a quarter of snapshots, shipments and production orders. Aggregates are rebuilt from the full facts."),
    ("Partitioning", "Snapshot facts are loaded one SnapshotDate month at a time in date order (zone-map pruning) and exported to Parquet hive-partitioned by year/month."),
    ("Inferred members", "A lot or shipment referencing a batch not yet in 02_manufacturing creates an inferred dim_batch row, completed when the batch arrives."),
]
table(ws, pd.DataFrame(assume, columns=["Topic", "Assumption / definition"]), 3, widths={"Topic": 24, "Assumption / definition": 140}, freeze=False)
for row in ws.iter_rows(min_row=4):
    for c in row:
        c.alignment = Alignment(wrap_text=True, vertical="top")

OUT.parent.mkdir(parents=True, exist_ok=True)
wb.save(OUT)
print("wrote", OUT.relative_to(ROOT))
