"""
Builds deliverables/01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Excel.xlsx from the live BI serving layer (Postgres bi.*) after the
base load + 2 refreshes. Ratios, deltas and percentages are Excel FORMULAS over the exported rows,
so the workbook can be audited cell by cell.

    python scripts/excel/build_bi_excel.py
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

OUT = ROOT / "deliverables" / "01_Phase1_SDI_Sales_Demand/Milestone2_BI" / "Milestone.2.SDI.BI.Excel.xlsx"
PG = psycopg2.connect(config.PG_DSN, options="-c timezone=UTC")
F = "Arial"
HDR, KPI_FILL = PatternFill("solid", fgColor="1F3A5F"), PatternFill("solid", fgColor="F3F2EE")
FORMULA_FILL = PatternFill("solid", fgColor="E8EEF6")
BOX = Border(*(Side(style="thin", color="D0D0D0"),) * 4)
PERIOD = ("CASE WHEN month_start < '2026-01-01' THEN 'Base 2023-2025' WHEN month_start < '2026-04-01' "
          "THEN 'Refresh 1 (2026Q1)' ELSE 'Refresh 2 (2026Q2)' END")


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
        c.font = Font(name=F, bold=True, color="FFFFFF", size=10)
        c.fill, c.border = HDR, BOX
        c.alignment = Alignment(wrap_text=True, vertical="center")
    for i, row in enumerate(df.itertuples(index=False), start=1):
        for j, v in enumerate(row):
            c = ws.cell(row=r0 + i, column=c0 + j, value=clean(v))
            c.font, c.border = Font(name=F, size=10), BOX
            if fmt and df.columns[j] in fmt:
                c.number_format = fmt[df.columns[j]]
    last = r0 + len(df)
    if name and len(df):
        t = Table(displayName=name, ref=f"{get_column_letter(c0)}{r0}:{get_column_letter(c0 + len(df.columns) - 1)}{last}")
        t.tableStyleInfo = TableStyleInfo(name="TableStyleLight9", showRowStripes=True)
        ws.add_table(t)
    for j, col in enumerate(df.columns):
        w = (widths or {}).get(col) or min(48, max(11, len(str(col)) + 2,
                                                  int(df[col].astype(str).str.len().quantile(0.9)) + 2 if len(df) else 11))
        ws.column_dimensions[get_column_letter(c0 + j)].width = w
    if freeze:
        ws.freeze_panes = ws.cell(row=r0 + 1, column=c0)
    return last


def formula_col(ws, r0: int, r1: int, col: int, header: str, f, fmt="0.00"):
    """Adds a formula column; f(row) -> '=...'."""
    h = ws.cell(row=r0, column=col, value=header)
    h.font, h.fill, h.border = Font(name=F, bold=True, color="FFFFFF", size=10), HDR, BOX
    h.alignment = Alignment(wrap_text=True)
    for r in range(r0 + 1, r1 + 1):
        c = ws.cell(row=r, column=col, value=f(r))
        c.number_format, c.fill, c.border, c.font = fmt, FORMULA_FILL, BOX, Font(name=F, size=10)
    ws.column_dimensions[get_column_letter(col)].width = max(14, len(header) + 2)


def L(c: int) -> str:
    return get_column_letter(c)


wb = Workbook()

# =============================================================== README
ws = wb.active
ws.title = "README"
title(ws, "Milestone 2 — SDI Business Intelligence (BI layer + dashboard refresh)",
      "Pharma Cold-Chain DWH + BI · Intelligent Data Architectures, Fall 2026 · Zuhaa Asif (29169), Kashaf Saleem (29175)")
log = pg("SELECT * FROM bi.refresh_log ORDER BY refresh_no")
rows = [
    ("Scope", "Phase 1 / Milestone 2: the SDI data mart is published to a BI serving layer (Postgres schema bi) by the Airflow DAG "
              "sdi_bi_refresh after every mart refresh, and three Grafana BI dashboards (A, B, C) + an overview read it. "
              "The warehouse and dashboards were refreshed twice: base load (2023-2025) -> refresh 1 (2026Q1) -> refresh 2 (2026Q2)."),
    ("Numbers", f"Exported from the live BI layer after {len(log)} publishes. Blue-shaded cells are Excel formulas over the exported rows."),
    ("", ""),
    ("Sheet", "What it shows"),
    ("Refresh_Log", "One row per BI publish: newest batch, new data window, fact row counts, publish time (bi.refresh_log)"),
    ("KPI_by_Refresh", "Headline KPIs frozen at each publish (bi.kpi_history) + formula deltas refresh-over-refresh + chart"),
    ("A_Hospital", "Dashboard A: forecast vs actual ratio, fill rate and unfulfilled demand per hospital and per data period (formulas)"),
    ("A_Monthly", "Dashboard A: monthly forecast vs consumed vs unfulfilled packs + chart"),
    ("B_Channel", "Dashboard B: Retail vs Hospital vs E-commerce revenue split, gross margin %, discount % per data period (formulas)"),
    ("B_Monthly", "Dashboard B: monthly net revenue by channel + chart"),
    ("B_Category_GM", "Dashboard B: gross margin % matrix disease category x channel (formulas)"),
    ("C_Movers", "Dashboard C: top-10 fast / bottom-10 slow movers after each refresh (how the ranking moved)"),
    ("C_Velocity", "Dashboard C: velocity rank within each therapeutic class, newest 3 months"),
    ("BI_Query_Perf", "Grafana widget queries against bi.* measured with pg_stat_statements (calls, mean / max ms)"),
    ("Dashboard_Catalog", "Every BI dashboard panel: type, title and the SQL it runs"),
    ("Assumptions", "BI assumptions and definitions"),
]
for i, (a, b) in enumerate(rows, start=4):
    ws.cell(row=i, column=1, value=a).font = Font(name=F, bold=True, size=10)
    ws.cell(row=i, column=2, value=b).font = Font(name=F, size=10)
    ws.cell(row=i, column=2).alignment = Alignment(wrap_text=True, vertical="top")
for c in (1, 2):
    ws.cell(row=7, column=c).fill = HDR
    ws.cell(row=7, column=c).font = Font(name=F, bold=True, color="FFFFFF")
ws.column_dimensions["A"].width, ws.column_dimensions["B"].width = 20, 125

# =============================================================== Refresh_Log
ws = wb.create_sheet("Refresh_Log")
title(ws, "BI refresh log", "bi.refresh_log — written by Airflow task sdi_bi_refresh.publish_bi_layer; refresh_no 0 = base load")
df = log[["refresh_no", "latest_label", "data_from", "data_through", "fact_sales_rows", "fact_hospital_rows",
          "sales_monthly_rows", "hospital_monthly_rows", "publish_seconds", "published_at", "dag_run_id"]]
last = table(ws, df, 4, name="RefreshLog", fmt={"fact_sales_rows": "#,##0", "fact_hospital_rows": "#,##0",
                                                 "sales_monthly_rows": "#,##0", "hospital_monthly_rows": "#,##0",
                                                 "publish_seconds": "0.00", "data_from": "yyyy-mm-dd",
                                                 "data_through": "yyyy-mm-dd", "published_at": "yyyy-mm-dd hh:mm"})
formula_col(ws, 4, last, 12, "New fact_sales rows (formula)", lambda r: f"=E{r}-IF(ROW()=5,0,E{r - 1})", "#,##0")

# =============================================================== KPI_by_Refresh
ws = wb.create_sheet("KPI_by_Refresh")
title(ws, "Headline KPIs after each refresh", "bi.kpi_history (frozen at each publish). Δ columns are formulas.")
k = pg("SELECT kpi, segment, refresh_no, value FROM bi.kpi_history")
piv = k.pivot_table(index=["kpi", "segment"], columns="refresh_no", values="value").reset_index()
piv.columns = ["KPI", "Segment"] + [("Base" if c == 0 else f"Refresh {c}") for c in piv.columns[2:]]
last = table(ws, piv, 4, name="KpiByRefresh", fmt={c: "#,##0.00" for c in piv.columns[2:]})
n = len(piv.columns)
if n >= 4:
    formula_col(ws, 4, last, n + 1, "Δ R1 - Base", lambda r: f"=IFERROR(D{r}-C{r},\"\")", "#,##0.00")
    formula_col(ws, 4, last, n + 2, "Δ% R1 vs Base", lambda r: f"=IFERROR((D{r}-C{r})/C{r},\"\")", "0.00%")
if n >= 5:
    formula_col(ws, 4, last, n + 3, "Δ R2 - R1", lambda r: f"=IFERROR(E{r}-D{r},\"\")", "#,##0.00")
    formula_col(ws, 4, last, n + 4, "Δ% R2 vs R1", lambda r: f"=IFERROR((E{r}-D{r})/D{r},\"\")", "0.00%")
rows_ns = [i for i, (kp, sg) in enumerate(zip(piv.KPI, piv.Segment)) if kp == "net_sales_latest_window" and sg != "All"]
if rows_ns:
    ch = BarChart(); ch.type = "col"; ch.title = "Net revenue of the newest 3 months by channel, per refresh"
    ch.y_axis.title = "USD"; ch.height, ch.width = 8, 18
    r0, r1 = 5 + rows_ns[0], 5 + rows_ns[-1]          # contiguous rows (pivot is sorted by kpi, segment)
    ch.add_data(Reference(ws, min_col=2, max_col=n, min_row=r0, max_row=r1), from_rows=True, titles_from_data=True)
    ch.set_categories(Reference(ws, min_col=3, max_col=n, min_row=4, max_row=4))
    ws.add_chart(ch, f"B{last + 3}")

# =============================================================== A_Hospital
ws = wb.create_sheet("A_Hospital")
title(ws, "Dashboard A — Hospital forecast vs actual consumption & unfulfilled demand",
      "bi.hospital_monthly, per hospital and data period. Ratio / fill rate / unfulfilled % are formulas.")
h = pg(f"""SELECT hospital_name AS "Hospital", hospital_type AS "Type", {PERIOD} AS "Data period",
           sum(forecast_packs) AS "Forecast packs", sum(consumed_packs) AS "Consumed packs",
           sum(requested_packs) AS "Requested packs", sum(received_packs) AS "Received packs",
           sum(unfulfilled_packs) AS "Unfulfilled packs", sum(stockout_days) AS "Stockout days"
           FROM bi.hospital_monthly GROUP BY 1, 2, 3 ORDER BY 1, 3""")
last = table(ws, h, 4, name="HospitalByPeriod", fmt={c: "#,##0" for c in h.columns[3:]})
formula_col(ws, 4, last, 10, "Actual / forecast", lambda r: f"=IFERROR(E{r}/D{r},\"\")", "0.000")
formula_col(ws, 4, last, 11, "Fill rate %", lambda r: f"=IFERROR(G{r}/F{r},\"\")", "0.00%")
formula_col(ws, 4, last, 12, "Unfulfilled % of demand", lambda r: f"=IFERROR(H{r}/(E{r}+H{r}),\"\")", "0.00%")
r = last + 2
ws.cell(row=r, column=1, value="Portfolio totals (formulas)").font = Font(name=F, bold=True, color="1F3A5F")
for i, (lab, f, fm) in enumerate([
        ("Actual / forecast (all hospitals, all periods)", f"=SUM(E5:E{last})/SUM(D5:D{last})", "0.000"),
        ("Fill rate %", f"=SUM(G5:G{last})/SUM(F5:F{last})", "0.00%"),
        ("Unfulfilled packs", f"=SUM(H5:H{last})", "#,##0"),
        ("Stockout days", f"=SUM(I5:I{last})", "#,##0")], start=1):
    a, b = ws.cell(row=r + i, column=1, value=lab), ws.cell(row=r + i, column=4, value=f)
    a.font, b.font, b.number_format, b.fill = Font(name=F, size=10), Font(name=F, bold=True), fm, KPI_FILL

ws = wb.create_sheet("A_Monthly")
title(ws, "Dashboard A — monthly forecast vs consumed vs unfulfilled", "bi.hospital_monthly; bias % is a formula")
hm = pg("""SELECT month_start AS "Month", sum(forecast_packs) AS "Forecast", sum(consumed_packs) AS "Consumed",
           sum(unfulfilled_packs) AS "Unfulfilled" FROM bi.hospital_monthly GROUP BY 1 ORDER BY 1""")
last = table(ws, hm, 4, name="HospitalMonthly", fmt={"Month": "mmm yyyy", "Forecast": "#,##0", "Consumed": "#,##0", "Unfulfilled": "#,##0"})
formula_col(ws, 4, last, 5, "Bias % (consumed-forecast)/forecast", lambda r: f"=IFERROR((C{r}-B{r})/B{r},\"\")", "0.00%")
ch = LineChart(); ch.title = "Forecast vs consumed packs per month"; ch.height, ch.width = 9, 24
ch.add_data(Reference(ws, min_col=2, max_col=4, min_row=4, max_row=last), titles_from_data=True)
ch.set_categories(Reference(ws, min_col=1, min_row=5, max_row=last)); ch.x_axis.number_format = "mmm yy"
ws.add_chart(ch, "G4")

# =============================================================== B_Channel
ws = wb.create_sheet("B_Channel")
title(ws, "Dashboard B — channel revenue split & gross margin", "bi.sales_monthly by channel and data period; % columns are formulas")
bc = pg(f"""SELECT channel_group AS "Channel", {PERIOD} AS "Data period", sum(txn_count) AS "Transactions",
            sum(quantity_packs) AS "Units", sum(gross_sales_usd) AS "Gross sales USD", sum(discount_usd) AS "Discount USD",
            sum(net_sales_usd) AS "Net revenue USD", sum(cogs_usd) AS "COGS USD", sum(gross_margin_usd) AS "Gross margin USD"
            FROM bi.sales_monthly GROUP BY 1, 2 ORDER BY 2, 1""")
last = table(ws, bc, 4, name="ChannelByPeriod", fmt={c: "#,##0" for c in bc.columns[2:]})
formula_col(ws, 4, last, 10, "GM %", lambda r: f"=IFERROR(I{r}/G{r},\"\")", "0.00%")
formula_col(ws, 4, last, 11, "Discount % of gross", lambda r: f"=IFERROR(F{r}/E{r},\"\")", "0.00%")
formula_col(ws, 4, last, 12, "Revenue share in period", lambda r: f"=IFERROR(G{r}/SUMIF($B$5:$B${last},B{r},$G$5:$G${last}),\"\")", "0.00%")
formula_col(ws, 4, last, 13, "Net revenue per txn", lambda r: f"=IFERROR(G{r}/C{r},\"\")", "#,##0.00")

ws = wb.create_sheet("B_Monthly")
title(ws, "Dashboard B — monthly net revenue by channel", "bi.sales_monthly; total and E-commerce share are formulas")
bm = pg("""SELECT month_start AS "Month",
           sum(net_sales_usd) FILTER (WHERE channel_group='Retail') AS "Retail",
           sum(net_sales_usd) FILTER (WHERE channel_group='Hospital') AS "Hospital",
           sum(net_sales_usd) FILTER (WHERE channel_group='E-commerce') AS "E-commerce"
           FROM bi.sales_monthly GROUP BY 1 ORDER BY 1""")
last = table(ws, bm, 4, name="ChannelMonthly", fmt={"Month": "mmm yyyy", "Retail": "#,##0", "Hospital": "#,##0", "E-commerce": "#,##0"})
formula_col(ws, 4, last, 5, "Total", lambda r: f"=SUM(B{r}:D{r})", "#,##0")
formula_col(ws, 4, last, 6, "E-commerce share", lambda r: f"=IFERROR(D{r}/E{r},\"\")", "0.00%")
ch = BarChart(); ch.type = "col"; ch.grouping = "stacked"; ch.overlap = 100
ch.title = "Monthly net revenue by channel (stacked)"; ch.height, ch.width = 9, 26
ch.add_data(Reference(ws, min_col=2, max_col=4, min_row=4, max_row=last), titles_from_data=True)
ch.set_categories(Reference(ws, min_col=1, min_row=5, max_row=last)); ch.x_axis.number_format = "mmm yy"
ws.add_chart(ch, "H4")

ws = wb.create_sheet("B_Category_GM")
title(ws, "Dashboard B — gross margin % matrix (disease category x channel)", "Net revenue and margin per cell exported; GM % cells are formulas")
g = pg("""SELECT disease_category AS "Disease category",
          sum(net_sales_usd) FILTER (WHERE channel_group='Retail') AS "Retail net", sum(gross_margin_usd) FILTER (WHERE channel_group='Retail') AS "Retail GM",
          sum(net_sales_usd) FILTER (WHERE channel_group='Hospital') AS "Hospital net", sum(gross_margin_usd) FILTER (WHERE channel_group='Hospital') AS "Hospital GM",
          sum(net_sales_usd) FILTER (WHERE channel_group='E-commerce') AS "E-com net", sum(gross_margin_usd) FILTER (WHERE channel_group='E-commerce') AS "E-com GM"
          FROM bi.sales_monthly GROUP BY 1 ORDER BY 1""")
last = table(ws, g, 4, name="CategoryGM", fmt={c: "#,##0" for c in g.columns[1:]})
formula_col(ws, 4, last, 8, "Retail GM %", lambda r: f"=IFERROR(C{r}/B{r},\"\")", "0.00%")
formula_col(ws, 4, last, 9, "Hospital GM %", lambda r: f"=IFERROR(E{r}/D{r},\"\")", "0.00%")
formula_col(ws, 4, last, 10, "E-com GM %", lambda r: f"=IFERROR(G{r}/F{r},\"\")", "0.00%")
formula_col(ws, 4, last, 11, "Best-margin channel", lambda r: f'=INDEX({{"Retail","Hospital","E-commerce"}},MATCH(MAX(H{r}:J{r}),H{r}:J{r},0))', "@")

# =============================================================== C_Movers
ws = wb.create_sheet("C_Movers")
title(ws, "Dashboard C — top-10 fast / bottom-10 slow movers after each refresh",
      "bi.top_movers_history: units in the newest 3 months at each publish. 'Changed?' is a formula.")
mv = pg("SELECT refresh_no, tier, rank_no, generic_name, therapeutic_class, units, window_from, window_to FROM bi.top_movers_history")
r0 = 4
for tier, label in (("fast", "Fast movers (top 10)"), ("slow", "Slow movers (bottom 10)")):
    ws.cell(row=r0, column=1, value=label).font = Font(name=F, bold=True, size=11, color="1F3A5F")
    t = mv[mv.tier == tier]
    piv = t.pivot_table(index="rank_no", columns="refresh_no", values="generic_name", aggfunc="first").reset_index()
    pu = t.pivot_table(index="rank_no", columns="refresh_no", values="units", aggfunc="first")
    piv.columns = ["Rank"] + [("Base" if c == 0 else f"Refresh {c}") for c in piv.columns[1:]]
    for c in pu.columns:
        piv[("Base" if c == 0 else f"Refresh {c}") + " units"] = pu[c].values
    last = table(ws, piv, r0 + 1, freeze=False, fmt={c: "#,##0" for c in piv.columns if "units" in c})
    nref = len(pu.columns)
    if nref >= 2:
        formula_col(ws, r0 + 1, last, len(piv.columns) + 1, "Changed vs previous refresh?",
                    lambda r: f'=IF({L(2 + nref - 1)}{r}={L(2 + nref - 2)}{r},"same","CHANGED")', "@")
    r0 = last + 3
wins = mv.drop_duplicates("refresh_no")[["refresh_no", "window_from", "window_to"]].sort_values("refresh_no")
table(ws, wins.rename(columns={"refresh_no": "Refresh", "window_from": "Window from", "window_to": "Window to"}), r0, freeze=False,
      fmt={"Window from": "yyyy-mm-dd", "Window to": "yyyy-mm-dd"})

ws = wb.create_sheet("C_Velocity")
title(ws, "Dashboard C — velocity rank within each therapeutic class (newest 3 months)", "Velocity tier: top 20% = Fast, bottom 20% = Slow")
v = pg("""WITH w AS (SELECT max(month_start) mx FROM bi.sales_monthly),
          u AS (SELECT therapeutic_class, generic_name, max(cold_chain_flag) cold, sum(quantity_packs) units, sum(net_sales_usd) net
                FROM bi.sales_monthly, w WHERE month_start > mx - interval '3 months' GROUP BY 1, 2)
          SELECT therapeutic_class AS "Therapeutic class", generic_name AS "Medicine", cold AS "Cold chain", units AS "Units",
                 net AS "Net revenue USD", rank() OVER (PARTITION BY therapeutic_class ORDER BY units DESC) AS "Rank in class",
                 CASE WHEN percent_rank() OVER (ORDER BY units DESC) <= 0.2 THEN 'Fast (top 20%)'
                      WHEN percent_rank() OVER (ORDER BY units DESC) >= 0.8 THEN 'Slow (bottom 20%)' ELSE 'Medium' END AS "Velocity"
          FROM u ORDER BY 1, 6""")
last = table(ws, v, 4, name="Velocity", fmt={"Units": "#,##0", "Net revenue USD": "#,##0"})
formula_col(ws, 4, last, 8, "Share of class units", lambda r: f"=D{r}/SUMIF($A$5:$A${last},A{r},$D$5:$D${last})", "0.00%")

# =============================================================== BI query performance
ws = wb.create_sheet("BI_Query_Perf")
title(ws, "BI widget query performance (Grafana -> Postgres bi.*)", "ops.bi_query_stats sampled from pg_stat_statements by sdi_bi_refresh")
qs = pg("""SELECT refresh_no AS "Refresh", left(regexp_replace(query_text, '\\s+', ' ', 'g'), 140) AS "Query", calls AS "Calls",
           round(mean_ms::numeric, 3) AS "Mean ms", round(max_ms::numeric, 3) AS "Max ms", rows_returned AS "Rows"
           FROM ops.bi_query_stats WHERE captured_at = (SELECT max(captured_at) FROM ops.bi_query_stats)
           ORDER BY mean_ms DESC""")
last = table(ws, qs, 4, name="BiQueryPerf", widths={"Query": 90}, fmt={"Calls": "#,##0", "Mean ms": "0.000", "Max ms": "0.000"})
if len(qs):
    r = last + 2
    for i, (lab, f, fm) in enumerate([("Total widget queries served", f"=SUM(C5:C{last})", "#,##0"),
                                      ("Call-weighted mean latency (ms)", f"=SUMPRODUCT(C5:C{last},D5:D{last})/SUM(C5:C{last})", "0.000"),
                                      ("Slowest widget query, max (ms)", f"=MAX(E5:E{last})", "0.000")]):
        ws.cell(row=r + i, column=2, value=lab).font = Font(name=F, bold=True, size=10)
        c = ws.cell(row=r + i, column=3, value=f); c.number_format, c.fill = fm, KPI_FILL

# =============================================================== catalog + assumptions
ws = wb.create_sheet("Dashboard_Catalog")
title(ws, "BI dashboard catalog", "Generated from grafana/bi_dashboards/*.json (scripts/dashboards/build_grafana_bi_dashboards.py)")
cat = []
for fjson in sorted((ROOT / "grafana" / "bi_dashboards").glob("*.json")):
    d = json.loads(fjson.read_text())
    for p in d["panels"]:
        if p["type"] != "row":
            cat.append((d["title"], p["type"], p["title"], p["targets"][0]["rawSql"][:400]))
table(ws, pd.DataFrame(cat, columns=["Dashboard", "Panel type", "Panel title", "SQL"]), 4, name="Catalog",
      widths={"Dashboard": 44, "Panel title": 48, "SQL": 110})

ws = wb.create_sheet("Assumptions")
title(ws, "BI assumptions and definitions")
assume = [
    ("Channel", "Retail = physical community/chain pharmacies; Hospital = sales by hospital pharmacies; E-commerce = SalesChannel 'Ecommerce'."),
    ("Actual / forecast", "consumed_packs / forecast_packs. 1.00 = perfect; < 1 hospitals over-forecast (hold safety stock), > 1 under-forecast."),
    ("Fill rate", "received_packs / requested_packs per hospital-medicine-month."),
    ("Unfulfilled demand", "UnfulfilledDemandPacks from the hospital ERP (generator rolls stock forward so shortages carry into refreshes)."),
    ("Gross margin", "net_sales - COGS; GM % = gross margin / net sales. COGS is taken from the source transaction."),
    ("Fast / slow movers", "Units sold in the newest 3 months of data (or of the selected time range); Fast = top 20% percent-rank, Slow = bottom 20%."),
    ("Refresh numbering", "0 = base load (instructor data 2023-2025); 1 = 2026Q1; 2 = 2026Q2. A republish of the same state overwrites its row (idempotent)."),
    ("History", "The warehouse is append-only: each refresh adds a quarter. bi.* snapshot tables are rebuilt from the full mart; bi.*_history keeps every publish."),
    ("Serving layer", "Grafana never opens DuckDB (single-writer). It reads Postgres bi.*, which Airflow republishes atomically after each mart load."),
    ("Unknown members", "Facts with unknown dimension keys map to surrogate -1 and are kept (reported as 'Unknown'); none occurred in this run."),
]
table(ws, pd.DataFrame(assume, columns=["Topic", "Assumption / definition"]), 3, widths={"Topic": 22, "Assumption / definition": 130}, freeze=False)

OUT.parent.mkdir(parents=True, exist_ok=True)
wb.save(OUT)
print("wrote", OUT.relative_to(ROOT))
