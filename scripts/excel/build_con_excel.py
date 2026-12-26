"""
Builds the Phase-4 workbook (deliverables/04_Phase4_CON_Enterprise_Constellation/Milestone.5.CON.Excel.xlsx) from the live
bi_con serving layer, the ops.* logs (SLA events, simulator, query layer) and the Airflow metadata DB, after the base plan +
2 refreshes (2027Q3 real-time, 2027Q4 batch). Safety stock, reorder point, order-up-to level, deltas, rates and speed-ups
are Excel FORMULAS over the exported inputs, so every planning number can be audited.

    python scripts/excel/build_con_excel.py
"""
from __future__ import annotations

import json
import sys
from decimal import Decimal
from pathlib import Path

import pandas as pd
import psycopg2
from openpyxl import Workbook
from openpyxl.chart import BarChart, LineChart, Reference
from openpyxl.formatting.rule import CellIsRule
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.table import Table, TableStyleInfo

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from pipeline import config  # noqa: E402

OUT = ROOT / "deliverables" / "04_Phase4_CON_Enterprise_Constellation" / "Milestone.5.CON.Excel.xlsx"
PG = psycopg2.connect(config.PG_DSN, options="-c timezone=UTC")
AF = psycopg2.connect(config.PG_DSN.rsplit("/", 1)[0] + "/airflow", options="-c timezone=UTC")
F = "Arial"
# Phase-4 palette: Living Coral + Aqua Splash (tints / shades), ink on light cells for print legibility
HDR = PatternFill("solid", fgColor="123A44")
KPI_FILL = PatternFill("solid", fgColor="E7F4F5")
FORMULA_FILL = PatternFill("solid", fgColor="FFE3DF")
CORAL_FILL, AQUA_FILL = PatternFill("solid", fgColor="FFB3AA"), PatternFill("solid", fgColor="C4E8E9")
BOX = Border(*(Side(style="thin", color="C9D6D8"),) * 4)


def q(sql: str, con=PG) -> pd.DataFrame:
    with con.cursor() as cur:
        cur.execute(sql)
        df = pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])
    for c in df.columns:
        if df[c].map(lambda v: isinstance(v, Decimal)).any():
            df[c] = df[c].map(lambda v: float(v) if isinstance(v, Decimal) else v)
    return df


def title(ws, text, sub=None):
    ws["A1"] = text
    ws["A1"].font = Font(name=F, size=14, bold=True, color="C2493F")
    if sub:
        ws["A2"] = sub
        ws["A2"].font = Font(name=F, size=9, italic=True, color="2F6E75")


def clean(v):
    if v is None or v is pd.NA or v is pd.NaT or (isinstance(v, float) and pd.isna(v)):
        return None
    if hasattr(v, "item"):
        v = v.item()
    if isinstance(v, pd.Timestamp):
        v = v.to_pydatetime()
    if getattr(v, "tzinfo", None) is not None:
        v = v.replace(tzinfo=None)
    if isinstance(v, (dict, list)):
        v = json.dumps(v)[:500]
    return v


L = get_column_letter


def table(ws, df, r0, c0=1, name=None, fmt=None, widths=None, freeze=True) -> int:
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
        t.tableStyleInfo = TableStyleInfo(name="TableStyleLight13", showRowStripes=True)
        ws.add_table(t)
    for j, col in enumerate(df.columns):
        w = (widths or {}).get(col) or min(46, max(11, len(str(col)) + 2,
                                                  int(df[col].astype(str).str.len().quantile(0.9)) + 2 if len(df) else 11))
        ws.column_dimensions[L(c0 + j)].width = w
    if freeze:
        ws.freeze_panes = ws.cell(row=r0 + 1, column=c0)
    return last


def fcol(ws, r0, r1, col, header, f, fmt="0.00"):
    h = ws.cell(row=r0, column=col, value=header)
    h.font, h.fill, h.border = Font(name=F, bold=True, color="FFFFFF", size=10), PatternFill("solid", fgColor="C2493F"), BOX
    h.alignment = Alignment(wrap_text=True)
    for r in range(r0 + 1, r1 + 1):
        c = ws.cell(row=r, column=col, value=f(r))
        c.number_format, c.fill, c.border, c.font = fmt, FORMULA_FILL, BOX, Font(name=F, size=10)
    ws.column_dimensions[L(col)].width = max(14, len(header) + 2)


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
    palette = ["FF6F61", "85CED1", "C2493F", "2F6E75", "FFB3AA", "C4E8E9", "5E2830"]
    for k, s in enumerate(ch.series):
        col = palette[k % len(palette)]
        if kind == "bar":
            s.graphicalProperties.solidFill = col
            s.graphicalProperties.line.solidFill = col
        else:
            s.graphicalProperties.line.solidFill = col
            s.graphicalProperties.line.width = 22000
            s.smooth = False
    ch.legend.overlay = False
    ch.x_axis.delete = ch.y_axis.delete = False
    ws.add_chart(ch, anchor)


def kv(ws, r, label, formula, fmt):
    ws.cell(row=r, column=1, value=label).font = Font(name=F, bold=True, size=10)
    c = ws.cell(row=r, column=2, value=formula)
    c.number_format, c.fill, c.font = fmt, KPI_FILL, Font(name=F, size=10, bold=True)


def plan_name(n: int) -> str:
    return {0: "Base (to 2027Q2)", 1: "Refresh 1 (2027Q3, real-time)", 2: "Refresh 2 (2027Q4, batch)"}.get(n, f"Plan {n}")


wb = Workbook()
log = q("SELECT * FROM bi_con.refresh_log ORDER BY plan_no")

# =============================================================== README
ws = wb.active
ws.title = "README"
title(ws, "Phase 4 (bonus) — Enterprise Fact Constellation: 360° inventory intelligence, refreshed twice",
      "Pharma Cold-Chain DWH + BI · Intelligent Data Architectures, Fall 2026 · Zuhaa Asif (29169), Kashaf Saleem (29175)")
rows = [
    ("Scope", "Phase 4 unifies the three marts (SDI sales & hospital demand, IER inventory / expiry / FEFO, TRC traceability & "
              "cold chain) into a fact constellation (DuckDB schema con) on the conformed Dim_Date, Dim_Medicine and Dim_Warehouse. "
              "It answers the inventory-management problem with ONE replenishment plan per refresh (safety stock, reorder point, "
              "order-up-to level, FEFO expiry-waste forecast, cold-chain QA hold, inter-warehouse transfers). One master Airflow DAG "
              "(master_constellation) orchestrates every phase DAG with cross-mart sensors, deadlines, task SLAs and retry policies."),
    ("Refreshes", f"{len(log)} plans published: " + "; ".join(f"{plan_name(int(r.plan_no))} = {r.plan_label} (as of {r.plan_date})"
                                                           for r in log.itertuples())),
    ("Formulas", "Coral-shaded cells are Excel formulas over the exported rows (safety stock, ROP, order-up-to, deltas, rates, speed-ups)."),
    ("", ""),
    ("Sheet", "What it shows"),
    ("Refresh_Log", "One row per constellation publish (bi_con.refresh_log)"),
    ("KPI_by_Plan", "Headline plan KPIs frozen at every publish (bi_con.kpi_history) + formula deltas + charts"),
    ("Plan_Actions", "Replenishment actions per plan (how the plan moved refresh over refresh) + chart"),
    ("Replenishment_Plan", "Newest plan, one row per warehouse x medicine; SS / ROP / S recomputed by formula from d, sd_d, LT, sd_LT, z"),
    ("Enterprise_KPI_Monthly", "con.agg_enterprise_kpi_monthly: sales, margin, turns, days of inventory, fill rate, stock-out, waste, "
                               "OTIF, excursions, exposure; gross margin % as formula + charts"),
    ("Warehouse_Scorecard", "Newest 13 weeks of bi_con.position_weekly per warehouse: outbound, receipts, cover, availability, waste, exposure"),
    ("Expiry_Forecast", "FEFO sell-down: lots that will expire before demand consumes them (newest plan); waste share formula"),
    ("Simulator", "Multi-threaded real-time simulator (ops.simulator_event): rows and throughput per domain per simulated week"),
    ("SLA_Events", "Deadline alerts, task SLA breaches, retries and on-time runs of every DAG (ops.sla_event) + summary formulas"),
    ("Master_DAG_Runs", "master_constellation task instances from the Airflow metadata DB (state, duration, try number)"),
    ("Query_Perf", "Constellation query catalog: drill-across baseline vs constellation tables, speed-up formula"),
    ("Dashboard_Catalog", "Every panel of the two Phase-4 dashboards and the SQL it runs"),
    ("Assumptions", "Definitions and assumptions behind every metric"),
]
for i, (a, b) in enumerate(rows, start=4):
    ws.cell(row=i, column=1, value=a).font = Font(name=F, bold=True, size=10)
    ws.cell(row=i, column=2, value=b).font = Font(name=F, size=10)
    ws.cell(row=i, column=2).alignment = Alignment(wrap_text=True, vertical="top")
for c in (1, 2):
    ws.cell(row=8, column=c).fill = HDR
    ws.cell(row=8, column=c).font = Font(name=F, bold=True, color="FFFFFF")
ws.column_dimensions["A"].width, ws.column_dimensions["B"].width = 24, 130

# =============================================================== Refresh_Log
ws = wb.create_sheet("Refresh_Log")
title(ws, "Constellation publishes — one row per plan", "bi_con.refresh_log")
rl = log.copy()
rl.insert(1, "plan", rl.plan_no.map(lambda n: plan_name(int(n))))
last = table(ws, rl, 4, name="RefreshLog", fmt={"position_rows": "#,##0", "plan_rows": "#,##0", "publish_seconds": "0.00",
                                                 "published_at": "yyyy-mm-dd hh:mm", "plan_date": "yyyy-mm-dd"},
             widths={"dag_run_id": 52})

# =============================================================== KPI_by_Plan
ws = wb.create_sheet("KPI_by_Plan")
title(ws, "Headline KPIs of each plan", "bi_con.kpi_history (frozen at every publish)")
kp = q("""SELECT kpi, max(value) FILTER (WHERE plan_no = 0) AS base, max(value) FILTER (WHERE plan_no = 1) AS refresh_1,
                 max(value) FILTER (WHERE plan_no = 2) AS refresh_2 FROM bi_con.kpi_history GROUP BY 1 ORDER BY 1""")
last = table(ws, kp, 4, name="KPIs", fmt={c: "#,##0.00" for c in ("base", "refresh_1", "refresh_2")}, widths={"kpi": 34})
fcol(ws, 4, last, 5, "Change base -> R2 (formula)", lambda r: f'=IF(OR(B{r}="",D{r}=""),"",D{r}-B{r})', "#,##0.00")
fcol(ws, 4, last, 6, "% change (formula)", lambda r: f'=IF(OR(B{r}="",B{r}=0,D{r}=""),"",(D{r}-B{r})/ABS(B{r}))', "0.0%")
r = last + 3
ws.cell(row=r, column=1, value="Plan lines needing action").font = Font(name=F, bold=True)
sub = kp[kp.kpi.isin(["expedite_lines", "replenish_lines", "transfer_lines"])].set_index("kpi").T
sub.insert(0, "plan", [plan_name(i) for i in range(len(sub))])
s_last = table(ws, sub.reset_index(drop=True), r + 1, name="ActionKpi", fmt={c: "0" for c in sub.columns[1:]}, freeze=False)
chart(ws, "bar", "Plan lines needing action", r + 1, s_last, 1, list(range(2, 2 + len(sub.columns) - 1)), f"H{r}", "lines")

# =============================================================== Plan_Actions
ws = wb.create_sheet("Plan_Actions")
title(ws, "Replenishment actions per plan", "bi_con.replenishment_plan (history of every plan is kept)")
acts = ["QA hold", "Expedite", "Transfer in", "Order now", "Markdown / transfer out", "Reduce", "OK"]
pa = q("SELECT plan_no, " + ", ".join(f"""count(*) FILTER (WHERE action = '{a}') AS "{a}\"""" for a in acts) +
       ", count(*) AS total_lines, round(sum(order_value_usd)::numeric, 0) AS order_value_usd FROM bi_con.replenishment_plan "
       "GROUP BY 1 ORDER BY 1")
pa.insert(1, "plan", pa.plan_no.map(lambda n: plan_name(int(n))))
last = table(ws, pa, 4, name="PlanActions", fmt={"order_value_usd": "$#,##0"})
fcol(ws, 4, last, len(pa.columns) + 1, "Healthy share (formula)", lambda r: f"=I{r}/J{r}", "0.0%")
fcol(ws, 4, last, len(pa.columns) + 2, "Urgent share P1 (formula)", lambda r: f"=(C{r}+D{r})/J{r}", "0.0%")
chart(ws, "bar", "Actions per plan", 4, last, 2, list(range(3, 10)), f"B{last + 3}", "lines", stacked=True, w=26, h=10)

# =============================================================== Replenishment_Plan
ws = wb.create_sheet("Replenishment_Plan")
title(ws, "Newest replenishment plan — SS / ROP / S recomputed by formula",
      "SS = z*SQRT(LT*sd_d^2 + d^2*sd_LT^2); ROP = d*LT + SS; S = d*(LT+R) + SS; z by ABC class: A 98% 2.05 · B 95% 1.65 · C 90% 1.28")
pl = q("""SELECT warehouse_id, medicine_id, generic_name, abc_class, service_level_pct, demand_per_day, demand_sd_per_day,
                 lead_time_days, lead_time_sd_days, review_days, safety_stock_packs, reorder_point_packs, order_up_to_packs,
                 available_packs, qa_hold_packs, forecast_waste_packs, in_transit_packs, inventory_position_packs, days_of_cover,
                 order_packs, transfer_packs, transfer_from_warehouse, order_value_usd, margin_at_risk_usd, action, priority, reason
          FROM bi_con.replenishment_plan WHERE plan_no = (SELECT max(plan_no) FROM bi_con.replenishment_plan)
          ORDER BY priority, warehouse_id, medicine_id""")
last = table(ws, pl, 4, name="Plan", fmt={"order_value_usd": "$#,##0", "margin_at_risk_usd": "$#,##0", "days_of_cover": "0.0"},
             widths={"reason": 60, "generic_name": 26})
n = len(pl.columns)
# columns: D abc, F d, G sd_d, H LT, I sd_LT, J R, K SS, L ROP, M S
fcol(ws, 4, last, n + 1, "z (formula)", lambda r: f'=IF(D{r}="A",2.05,IF(D{r}="B",1.65,1.28))', "0.00")
z = L(n + 1)
fcol(ws, 4, last, n + 2, "SS (formula)", lambda r: f"={z}{r}*SQRT(H{r}*G{r}^2+F{r}^2*I{r}^2)", "#,##0")
fcol(ws, 4, last, n + 3, "ROP (formula)", lambda r: f"=F{r}*H{r}+{L(n + 2)}{r}", "#,##0")
fcol(ws, 4, last, n + 4, "Order-up-to S (formula)", lambda r: f"=F{r}*(H{r}+J{r})+{L(n + 2)}{r}", "#,##0")
fcol(ws, 4, last, n + 5, "ROP check: formula - published", lambda r: f"={L(n + 3)}{r}-L{r}", "#,##0")
fcol(ws, 4, last, n + 6, "Below ROP? (formula)", lambda r: f'=IF(R{r}<={L(n + 3)}{r},"yes","no")', "@")
ws.conditional_formatting.add(f"Y5:Y{last}", CellIsRule(operator="equal", formula=['"Expedite"'], fill=CORAL_FILL))
ws.conditional_formatting.add(f"Y5:Y{last}", CellIsRule(operator="equal", formula=['"OK"'], fill=AQUA_FILL))
r = last + 2
kv(ws, r, "Lines (formula)", f"=COUNTA(A5:A{last})", "#,##0")
kv(ws, r + 1, "Order value USD (formula)", f"=SUM(W5:W{last})", "$#,##0")
kv(ws, r + 2, "Max |ROP difference| (rounding only)", f"=MAX(INDEX(ABS({L(n + 5)}5:{L(n + 5)}{last}),0))", "#,##0.0")

# =============================================================== Enterprise_KPI_Monthly
ws = wb.create_sheet("Enterprise_KPI_Monthly")
title(ws, "Enterprise KPIs by month — one row per month across all three marts", "bi_con.kpi_monthly = con.agg_enterprise_kpi_monthly")
km = q("SELECT * FROM bi_con.kpi_monthly ORDER BY month_start")
money = {c: "$#,##0" for c in km.columns if c.endswith("_usd")}
pct = {c: "0.0" for c in km.columns if c.endswith("_pct")}
last = table(ws, km, 4, name="KpiMonthly", fmt={"month_start": "yyyy-mm", **money, **pct,
                                               "inventory_turns_annualised": "0.00", "days_of_inventory": "0.0"})
n = len(km.columns)
ci = {c: L(i + 1) for i, c in enumerate(km.columns)}
fcol(ws, 4, last, n + 1, "Gross margin % (formula)",
     lambda r: f'=IF({ci["net_sales_usd"]}{r}=0,"",{ci["gross_margin_usd"]}{r}/{ci["net_sales_usd"]}{r})', "0.0%")
fcol(ws, 4, last, n + 2, "Turns x days check (formula ~365)",
     lambda r: f'=IF({ci["days_of_inventory"]}{r}="","",{ci["inventory_turns_annualised"]}{r}*{ci["days_of_inventory"]}{r})', "0")
cols = list(km.columns)
chart(ws, "line", "Inventory turns (annualised)", 4, last, 1, [cols.index("inventory_turns_annualised") + 1], f"B{last + 3}", "turns")
chart(ws, "line", "Hospital fill rate vs stock-out rate (%)", 4, last, 1,
      [cols.index("hospital_fill_rate_pct") + 1, cols.index("stockout_rate_pct") + 1], f"N{last + 3}", "%")

# =============================================================== Warehouse_Scorecard
ws = wb.create_sheet("Warehouse_Scorecard")
title(ws, "Warehouse scorecard — newest 13 weeks of the weekly position snapshot", "bi_con.position_weekly")
wsc = q("""SELECT warehouse_id, max(warehouse_name) warehouse_name, sum(outbound_packs) outbound_packs, sum(receipts_packs) receipts_packs,
                  sum(demand_packs) retail_hospital_demand_packs, round(avg(availability_pct)::numeric, 2) availability_pct,
                  sum(stockout_days) stockout_days, round(sum(waste_value_usd)::numeric) waste_value_usd,
                  sum(excursions) excursions, round(sum(value_exposed_usd)::numeric) value_exposed_usd,
                  round(sum(eow_available_packs) FILTER (WHERE week_start = (SELECT max(week_start) FROM bi_con.position_weekly))
                        ::numeric) closing_packs
           FROM bi_con.position_weekly WHERE week_start > (SELECT max(week_start) FROM bi_con.position_weekly) - 91
           GROUP BY 1 ORDER BY 1""")
last = table(ws, wsc, 4, name="Scorecard", fmt={"waste_value_usd": "$#,##0", "value_exposed_usd": "$#,##0",
                                                "outbound_packs": "#,##0", "receipts_packs": "#,##0", "closing_packs": "#,##0"})
fcol(ws, 4, last, 12, "Days of cover (formula)", lambda r: f"=IF(C{r}=0,\"\",K{r}/(C{r}/91))", "0.0")
fcol(ws, 4, last, 13, "Receipts / outbound (formula)", lambda r: f"=IF(C{r}=0,\"\",D{r}/C{r})", "0.00")
chart(ws, "bar", "Outbound vs receipts, newest 13 weeks (packs)", 4, last, 1, [3, 4], f"B{last + 3}", "packs")

# =============================================================== Expiry_Forecast
ws = wb.create_sheet("Expiry_Forecast")
title(ws, "FEFO sell-down: lots that will expire before demand consumes them", "bi_con.lot_expiry_forecast (newest plan)")
ef = q("""SELECT warehouse_id, generic_name, warehouse_lot_id, expiry_date, days_to_expiry, available_packs,
                 sellable_before_expiry, forecast_waste_packs, round(forecast_waste_value_usd::numeric, 2) forecast_waste_value_usd
          FROM bi_con.lot_expiry_forecast WHERE forecast_waste_packs > 0 ORDER BY forecast_waste_value_usd DESC LIMIT 300""")
last = table(ws, ef, 4, name="Expiry", fmt={"expiry_date": "yyyy-mm-dd", "forecast_waste_value_usd": "$#,##0.00"})
fcol(ws, 4, last, 10, "Waste share of lot (formula)", lambda r: f"=IF(F{r}=0,\"\",H{r}/F{r})", "0.0%")
r = last + 2
kv(ws, r, "Forecast waste USD (formula)", f"=SUM(I5:I{last})", "$#,##0")
kv(ws, r + 1, "Lots at risk (formula)", f"=COUNTA(C5:C{last})", "#,##0")

# =============================================================== Simulator
ws = wb.create_sheet("Simulator")
title(ws, "Real-time simulator — 5 producer threads + clock, one tick = one simulated week",
      "ops.simulator_event (manufacturing incl. master, shipments, warehouse, sales + hospital demand, IoT streamed live)")
sim = q("""SELECT sim_run_id, refresh_label, tick, min(sim_week_start) sim_week_start,
                  sum(rows_committed) FILTER (WHERE domain = 'manufacturing') manufacturing,
                  sum(rows_committed) FILTER (WHERE domain = 'shipments') shipments,
                  sum(rows_committed) FILTER (WHERE domain = 'warehouse') warehouse,
                  sum(rows_committed) FILTER (WHERE domain = 'sales') sales_hospital,
                  sum(rows_committed) FILTER (WHERE domain = 'iot') iot,
                  round(max(seconds)::numeric, 2) slowest_thread_s
           FROM ops.simulator_event GROUP BY 1, 2, 3 ORDER BY 1, 3""")
last = table(ws, sim, 4, name="Simulator", fmt={"sim_week_start": "yyyy-mm-dd"}, widths={"sim_run_id": 30})
fcol(ws, 4, last, 11, "Rows in tick (formula)", lambda r: f"=SUM(E{r}:I{r})", "#,##0")
fcol(ws, 4, last, 12, "Rows / s (formula)", lambda r: f'=IF(J{r}=0,"",K{r}/J{r})', "#,##0")
if len(sim):
    chart(ws, "bar", "Rows committed per simulated week", 4, last, 3, [5, 6, 7, 8, 9], f"N4", "rows", stacked=True, w=24)
dom = q("""SELECT domain, count(*) slices, sum(rows_emitted) rows_emitted, sum(rows_committed) rows_committed,
                  round(avg(events_per_s)::numeric, 1) avg_events_per_s, count(*) FILTER (WHERE upper(status) <> 'OK') failed_slices
           FROM ops.simulator_event GROUP BY 1 ORDER BY 1""")
r = last + 3
ws.cell(row=r, column=1, value="Per producer thread").font = Font(name=F, bold=True)
d_last = table(ws, dom, r + 1, name="SimDomains", freeze=False)
fcol(ws, r + 1, d_last, 7, "Commit ratio (formula)", lambda rr: f'=IF(C{rr}=0,"",D{rr}/C{rr})', "0.0%")

# =============================================================== SLA_Events
ws = wb.create_sheet("SLA_Events")
title(ws, "SLA monitoring — Airflow deadline alerts, task SLAs, retries, on-time runs",
      "ops.sla_event · deadlines per DAG in pipeline/orchestration/sla.py · retries 3, 20 s exponential back-off (max 5 min)")
from pipeline.orchestration.sla import DAG_DEADLINES  # noqa: E402
runs = q("""SELECT dag_id, count(*) FILTER (WHERE state = 'success') successful_runs,
                   count(*) FILTER (WHERE state = 'failed') failed_runs,
                   round((max(extract(epoch FROM end_date - start_date)) FILTER (WHERE state = 'success') / 60)::numeric, 2)
                   slowest_run_min
            FROM dag_run WHERE start_date > now() - interval '30 days' GROUP BY 1""", AF).set_index("dag_id")
evs = q("""SELECT dag_id, count(*) FILTER (WHERE kind = 'DEADLINE_MISSED') deadline_missed,
                  count(*) FILTER (WHERE kind = 'TASK_RETRY') task_retries,
                  count(*) FILTER (WHERE kind = 'RUN_OK') task_sla_ok, count(*) FILTER (WHERE kind = 'TASK_SLA_BREACH') task_sla_breach
           FROM ops.sla_event GROUP BY 1""").set_index("dag_id")
summ = pd.DataFrame([{"dag_id": dag, "deadline_min": dl, **runs.reindex([dag]).iloc[0].to_dict(),
                      **evs.reindex([dag]).fillna(0).iloc[0].to_dict()} for dag, dl in DAG_DEADLINES.items()])
last = table(ws, summ, 4, name="SlaSummary", fmt={"slowest_run_min": "0.00"}, freeze=False)
# B deadline_min, C successful_runs, D failed_runs, E slowest_run_min, F deadline_missed, G retries, H task_sla_ok, I breach
fcol(ws, 4, last, 10, "Slowest run / deadline (formula)", lambda r: f'=IF(OR(B{r}="",B{r}=0,E{r}=""),"",E{r}/B{r})', "0.0%")
fcol(ws, 4, last, 11, "Task SLA pass rate (formula)", lambda r: f'=IF(H{r}+I{r}=0,"",H{r}/(H{r}+I{r}))', "0.0%")
r = last + 3
ev = q("""SELECT recorded_at, kind, dag_id, task_id, target_seconds, round(actual_seconds::numeric, 1) actual_seconds, details
          FROM ops.sla_event ORDER BY recorded_at DESC LIMIT 400""")
ws.cell(row=r, column=1, value="Event log (newest first)").font = Font(name=F, bold=True)
table(ws, ev, r + 1, name="SlaEvents", fmt={"recorded_at": "yyyy-mm-dd hh:mm:ss"}, widths={"details": 90}, freeze=False)

# =============================================================== Master_DAG_Runs
ws = wb.create_sheet("Master_DAG_Runs")
title(ws, "master_constellation — every task instance", "Airflow metadata DB (task_instance), newest runs first")
md = q("""SELECT run_id, task_id, state, try_number, start_date, end_date,
                 round(extract(epoch FROM end_date - start_date)::numeric, 1) seconds
          FROM task_instance WHERE dag_id = 'master_constellation' ORDER BY start_date DESC NULLS LAST, task_id""", AF)
last = table(ws, md, 4, name="MasterRuns", fmt={"start_date": "yyyy-mm-dd hh:mm:ss", "end_date": "yyyy-mm-dd hh:mm:ss"},
             widths={"run_id": 58, "task_id": 32})
r = last + 2
kv(ws, r, "Task instances (formula)", f"=COUNTA(B5:B{last})", "#,##0")
kv(ws, r + 1, "Succeeded (formula)", f'=COUNTIF(C5:C{last},"success")', "#,##0")
kv(ws, r + 2, "Failed (formula)", f'=COUNTIF(C5:C{last},"failed")', "#,##0")

# =============================================================== Query_Perf
ws = wb.create_sheet("Query_Perf")
title(ws, "Constellation query layer: drill-across baseline vs constellation tables",
      "ops.query_log, query_name LIKE 'CA%' — medians over all runs (pipeline/constellation/catalog.py)")
qp = q("""SELECT query_name, max(widget) widget,
                 percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE variant = 'baseline') baseline_ms,
                 percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE variant = 'optimized') optimized_ms,
                 count(*) executions, count(*) FILTER (WHERE status = 'FAILED') failed
          FROM ops.query_log WHERE query_name LIKE 'CA%%' GROUP BY 1 ORDER BY 1""")
last = table(ws, qp, 4, name="QueryPerf", fmt={"baseline_ms": "0.00", "optimized_ms": "0.00"}, widths={"widget": 64})
fcol(ws, 4, last, 7, "Speed-up x (formula)", lambda r: f'=IF(OR(C{r}="",D{r}=""),"",C{r}/D{r})', "0.0")
chart(ws, "bar", "Median ms: baseline vs optimized", 4, last, 1, [3, 4], f"I4", "ms")
r = last + 2
kv(ws, r, "Executions (formula)", f"=SUM(E5:E{last})", "#,##0")
kv(ws, r + 1, "Query error rate (formula)", f"=SUM(F5:F{last})/SUM(E5:E{last})", "0.00%")

# =============================================================== Dashboard_Catalog
ws = wb.create_sheet("Dashboard_Catalog")
title(ws, "Phase-4 dashboard catalog", "Generated from grafana/con_dashboards/*.json (scripts/dashboards/build_grafana_con_dashboards.py)")
cat = []
for fjson in sorted((ROOT / "grafana" / "con_dashboards").glob("*.json")):
    d = json.loads(fjson.read_text(encoding="utf-8"))
    for p in d["panels"]:
        if p["type"] not in ("row", "text"):
            cat.append((d["title"], p["type"], p["title"], p["targets"][0]["rawSql"][:400]))
table(ws, pd.DataFrame(cat, columns=["Dashboard", "Panel type", "Panel title", "SQL"]), 4, name="Catalog",
      widths={"Dashboard": 46, "Panel title": 52, "SQL": 110})

# =============================================================== Assumptions
ws = wb.create_sheet("Assumptions")
title(ws, "Assumptions and metric definitions (Phase 4)")
assume = [
    ("Constellation", "Facts of the three marts share the conformed Dim_Date, Dim_Medicine (SCD-2, current row) and Dim_Warehouse. "
                      "Cross-mart questions are answered by aggregating every fact to the common grain FIRST, then joining (drill-across), "
                      "so no fact is double counted by a fan-out join."),
    ("Position grain", "con.fact_inventory_position_weekly = one week x warehouse x medicine (periodic snapshot): outbound, demand, "
                       "receipts, end-of-week stock and value, expiry buckets, waste, stock-out / below-safety / overstock days, "
                       "excursions and exposed value."),
    ("Demand", "Retail sales in the dataset are a sample (~6% of warehouse outbound), so demand per day d = IER outbound (agg_stock_daily."
               "shipped_packs) over the trailing 8 weeks x an SDI demand signal = clip(1 + hospital_share x (hospital_trend - 1) + "
               "(1 - hospital_share) x (sales_trend - 1), 0.8, 1.3); sales trend = last 8 weeks vs the same weeks a year earlier, "
               "hospital trend = the SDI hospital demand-trend index."),
    ("Service level", "ABC class by enterprise net sales: A (top 80%) 98% z = 2.05, B (next 15%) 95% z = 1.65, C 90% z = 1.28."),
    ("Safety stock", "SS = z x sqrt(LT x sd_d^2 + d^2 x sd_LT^2): demand and lead-time uncertainty. LT, sd_LT = production "
                     "order -> release (IER fact_production_batch, per medicine) + plant -> warehouse transit (IER "
                     "fact_inbound_shipment, per warehouse x medicine, falling back to the warehouse)."),
    ("ROP / S", "ROP = d x LT + SS; order-up-to S = d x (LT + R) + SS with R = review cycle from the master data (default 7 days). "
                "Order quantity = S - inventory position - planned transfer, only when position <= ROP."),
    ("Inventory position", "Usable stock (available - QA hold - forecast expiry waste) + in-transit inbound."),
    ("Expiry waste", "FEFO sell-down per lot over a 180-day horizon: demand consumes the earliest-expiring lots first; anything not consumed "
                     "before (expiry - minimum remaining shelf life) is forecast waste."),
    ("QA hold", "Packs at a warehouse exposed to a TRC excursion in the last 14 days, plus inbound lines from reject-candidate shipments."),
    ("Transfers", "Greedy: a warehouse at/below ROP pulls from the warehouse with the largest surplus above its own S for the same "
                  "medicine; a donor never drops below S, and token transfers (< 25% of the need) are skipped in favour of ordering."),
    ("Action priority", "1 QA hold / Expedite (position < SS) · 2 Transfer in / Order now (position <= ROP) · 3 Markdown / transfer out "
                        "(forecast waste) · 4 Reduce (no demand, or position > 2 x S) · 5 OK."),
    ("Turns", "Inventory turns (annualised) = 12 x monthly outbound value / average stock value; days of inventory = 365 / turns."),
    ("Refreshes", "Phase 4 plan 0 = base (all history through 2027Q2), plan 1 = 2027Q3 delivered by the real-time simulator, plan 2 = "
                  "2027Q4 delivered in batch (oversampling refresh_id 7 and 8)."),
    ("Real-time", "The simulator replays a generated quarter as 13 weekly ticks; 5 producer threads write their slice of each week, a "
                  "barrier releases them together, IoT readings are posted to the ingestion API in paced micro-batches."),
    ("SLA", "Each DAG has a deadline (Airflow 3 Deadline Alert, measured from when the run was queued); key tasks have SLA targets "
            "checked at the end of the master run; every retry is logged. All go to ops.sla_event."),
]
table(ws, pd.DataFrame(assume, columns=["Topic", "Assumption / definition"]), 3, widths={"Topic": 22, "Assumption / definition": 140},
      freeze=False)
for row in ws.iter_rows(min_row=4):
    for c in row:
        c.alignment = Alignment(wrap_text=True, vertical="top")

OUT.parent.mkdir(parents=True, exist_ok=True)
wb.save(OUT)
print("wrote", OUT.relative_to(ROOT))
