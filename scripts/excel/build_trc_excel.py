"""
Builds the Phase-3 workbook (deliverables/03_Phase3_TRC_Traceability_ColdChain/Milestone.4.TRC.Excel.xlsx) from the live BI serving layer (Postgres
bi_trc.*), the speed layer (trc_live.*), ops.* logs and the DuckDB traceability mart, after the base load + 2
refreshes. Rates, shares, deltas, cost ratios and the detection recall are Excel FORMULAS over the exported rows,
so every number can be audited; the zone heatmap uses Excel colour-scale conditional formatting.

    python scripts/excel/build_trc_excel.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import psycopg2
from openpyxl import Workbook
from openpyxl.chart import BarChart, LineChart, Reference
from openpyxl.formatting.rule import ColorScaleRule
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.table import Table, TableStyleInfo

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from pipeline import config  # noqa: E402
from pipeline.db import duck  # noqa: E402

OUT = ROOT / "deliverables" / "03_Phase3_TRC_Traceability_ColdChain" / "Milestone.4.TRC.Excel.xlsx"
PG = psycopg2.connect(config.PG_DSN, options="-c timezone=UTC")
F = "Arial"
HDR, KPI_FILL = PatternFill("solid", fgColor="1F3A5F"), PatternFill("solid", fgColor="F3F2EE")
FORMULA_FILL = PatternFill("solid", fgColor="E8EEF6")
BOX = Border(*(Side(style="thin", color="D0D0D0"),) * 4)


def pg(sql: str) -> pd.DataFrame:
    from decimal import Decimal
    with PG.cursor() as cur:
        cur.execute(sql)
        df = pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])
    for c in df.columns:                      # Postgres numeric -> Decimal; Excel and pandas maths want floats
        if df[c].map(lambda v: isinstance(v, Decimal)).any():
            df[c] = df[c].map(lambda v: float(v) if isinstance(v, Decimal) else v)
    return df


def title(ws, text, sub=None):
    ws["A1"] = text
    ws["A1"].font = Font(name=F, size=14, bold=True, color="1F3A5F")
    if sub:
        ws["A2"] = sub
        ws["A2"].font = Font(name=F, size=9, italic=True, color="555555")


def clean(v):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    if v is pd.NA or v is pd.NaT:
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


def L(c: int) -> str:
    return get_column_letter(c)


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
    ch.roundedCorners = False
    ch.legend.overlay = False
    ch.x_axis.delete = False
    ch.y_axis.delete = False
    ws.add_chart(ch, anchor)


def kv(ws, r, label, formula, fmt):
    ws.cell(row=r, column=1, value=label).font = Font(name=F, bold=True, size=10)
    c = ws.cell(row=r, column=2, value=formula)
    c.number_format, c.fill, c.font = fmt, KPI_FILL, Font(name=F, size=10, bold=True)


wb = Workbook()
log = pg("SELECT * FROM bi_trc.refresh_log ORDER BY refresh_no")
LBL = {0: "Base (Q4 2026)", 1: "Refresh 1 (Q1 2027)", 2: "Refresh 2 (Q2 2027)"}

# =============================================================== README
ws = wb.active
ws.title = "README"
title(ws, "Phase 3 — End-to-End Traceability & Cold-Chain Performance (TRC) data mart + BI, refreshed twice",
      "Pharma Cold-Chain DWH + BI · Intelligent Data Architectures, Fall 2026 · Zuhaa Asif (29169), Kashaf Saleem (29175)")
rows = [
    ("Scope", "Phase 3: traceability & IoT telemetry mart (DuckDB schema trc) built from 03_manufacturer_delivery, 04_warehouse and "
              "07_iot_streaming (+ conformed Dim_Medicine / Dim_Date of Phase 1 and warehouse / zone / carrier / plant / batch of Phase 2). "
              "A 2-minute micro-batch DAG range-validates every reading against the medicine's limits (speed layer trc_live), the "
              "batch DAG builds the mart, trc_bi_refresh publishes bi_trc; 4 Grafana dashboards. Base = all history through Dec 2026; "
              "refresh 1 = 2027Q1; refresh 2 = 2027Q2."),
    ("Numbers", f"Exported from the live serving / speed layers after {len(log)} publishes (data through: "
                f"{', '.join(str(d) for d in log.data_through)}). Blue-shaded cells are Excel formulas over the exported rows."),
    ("", ""),
    ("Sheet", "What it shows"),
    ("Refresh_Log", "One row per publish: newest batch, new data window, fact row counts, publish time (bi_trc.refresh_log)"),
    ("KPI_by_Refresh", "Headline KPIs of the newest quarter frozen at each publish (bi_trc.kpi_history) + formula deltas + charts"),
    ("A_Zone_Heatmap", "Dashboard A: warehouse zone x week, max degrees outside the band (colour scale = Excel heatmap), newest 26 weeks"),
    ("A_Excursions", "Dashboard A/C: every excursion episode of the two refreshes (type, severity, duration, peak, exposed packs / value)"),
    ("A_Vehicle_Trips", "Dashboard A/C: in-transit trips with an excursion: batch, plant, vehicle, carrier, warehouse, MKT, verdict"),
    ("A_Detection_Recall", "Injected cold-chain scenarios (generator ground truth) vs episodes found by the stream processor; recall formula"),
    ("B_Carrier_Scorecard", "Dashboard B: carrier x mode OTIF / on-time / in-full and freight efficiency, all as formulas over line counts / sums"),
    ("B_Carrier_Monthly", "Dashboard B: monthly OTIF and freight per pack per carrier + charts"),
    ("B_OTIF_Failures", "Dashboard B: lines that missed OTIF by exception reason x carrier (formula totals)"),
    ("C_Validation", "Dynamic range validation: DWH decision vs device flag per logger type; where the limits come from"),
    ("Microbatch_Log", "ops.trc_microbatch_log: every 2-minute micro-batch (readings, breaches, episodes, seconds, backlog) + throughput formula"),
    ("Mart_Rows", "Fact rows per batch label in the DuckDB trc mart (proof of append-only refreshes)"),
    ("Partitions", "trc.etl_partition_log: one row per event-month partition of fact_sensor_reading loaded"),
    ("Query_Perf", "Phase-3 query catalog: median baseline (reading / line facts) vs optimized (hourly snapshot / aggregates), speed-up formula"),
    ("Dashboard_Catalog", "Every TRC dashboard panel: type, title and the SQL it runs"),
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
title(ws, "Refresh log — one row per publish of the TRC serving layer", "bi_trc.refresh_log")
rl = log[["refresh_no", "latest_label", "data_from", "data_through", "reading_rows", "hourly_rows", "excursion_rows",
          "shipment_lines", "publish_seconds", "published_at"]].copy()
last = table(ws, rl, 4, name="RefreshLog", fmt={"reading_rows": "#,##0", "hourly_rows": "#,##0", "publish_seconds": "0.00",
                                                 "published_at": "yyyy-mm-dd hh:mm", "data_from": "yyyy-mm-dd",
                                                 "data_through": "yyyy-mm-dd"})
formula_col(ws, 4, last, 11, "Readings added (formula)", lambda r: f"=IF(ROW()=5,E{r},E{r}-E{r - 1})", "#,##0")
formula_col(ws, 4, last, 12, "Shipment lines added (formula)", lambda r: f"=IF(ROW()=5,H{r},H{r}-H{r - 1})", "#,##0")

# =============================================================== KPI_by_Refresh
ws = wb.create_sheet("KPI_by_Refresh")
title(ws, "Headline KPIs of the newest quarter after each refresh", "bi_trc.kpi_history, segment = All (frozen at every publish)")
kp = pg("""SELECT kpi, max(value) FILTER (WHERE refresh_no = 0) AS base, max(value) FILTER (WHERE refresh_no = 1) AS refresh_1,
                  max(value) FILTER (WHERE refresh_no = 2) AS refresh_2
           FROM bi_trc.kpi_history WHERE segment = 'All' GROUP BY 1 ORDER BY 1""")
last = table(ws, kp, 4, name="KPIs", fmt={"base": "#,##0.00", "refresh_1": "#,##0.00", "refresh_2": "#,##0.00"},
             widths={"kpi": 32})
formula_col(ws, 4, last, 5, "Change base -> R2 (formula)", lambda r: f'=IF(OR(B{r}="",D{r}=""),"",D{r}-B{r})', "#,##0.00")
formula_col(ws, 4, last, 6, "% change (formula)", lambda r: f'=IF(OR(B{r}="",B{r}=0,D{r}=""),"",(D{r}-B{r})/ABS(B{r}))', "0.0%")
r = last + 3
ws.cell(row=r, column=1, value="Delivery performance (%)").font = Font(name=F, bold=True)
perf = kp[kp.kpi.isin(["otif_pct", "on_time_pct", "in_full_pct", "cold_chain_intact_pct"])].set_index("kpi").T
perf.insert(0, "load", [LBL[0], LBL[1], LBL[2]])
p_last = table(ws, perf.reset_index(drop=True), r + 1, name="Perf", fmt={c: "0.0" for c in perf.columns[1:]}, freeze=False)
chart(ws, "bar", "OTIF / on time / in full / cold chain intact (%)", r + 1, p_last, 1, list(range(2, 2 + len(perf.columns) - 1)),
      f"H{r}", "%")
r = p_last + 3
ws.cell(row=r, column=1, value="Excursion episodes in the newest quarter").font = Font(name=F, bold=True)
exc = kp[kp.kpi.isin(["zone_excursions", "transit_excursions", "critical_excursions"])].set_index("kpi").T
exc.insert(0, "load", [LBL[0], LBL[1], LBL[2]])
e_last = table(ws, exc.reset_index(drop=True), r + 1, name="ExcKpi", fmt={c: "0" for c in exc.columns[1:]}, freeze=False)
chart(ws, "bar", "Excursion episodes by type", r + 1, e_last, 1, list(range(2, 2 + len(exc.columns) - 1)), f"H{r + 14}", "episodes")

# =============================================================== A_Zone_Heatmap
ws = wb.create_sheet("A_Zone_Heatmap")
title(ws, "Warehouse zone x week — max degrees C outside the medicine band (newest 26 weeks)",
      "bi_trc.zone_daily; 0 = always in band. Colour scale: green 0 -> red max. Each refresh adds 13 weeks on the right.")
zd = pg("""SELECT storage_zone_id, date_trunc('week', day)::date AS wk, max(max_dev_c) AS dev
           FROM bi_trc.zone_daily WHERE day > (SELECT max(day) FROM bi_trc.zone_daily) - 182 GROUP BY 1, 2""")
hm = zd.pivot(index="storage_zone_id", columns="wk", values="dev").fillna(0).sort_index()
hm.columns = [c.strftime("%d %b %y") for c in hm.columns]
hm = hm.reset_index().rename(columns={"storage_zone_id": "Zone"})
last = table(ws, hm, 4, fmt={c: "0.0" for c in hm.columns[1:]}, widths={c: 8 for c in hm.columns[1:]} | {"Zone": 16})
rng = f"B5:{L(len(hm.columns))}{last}"
ws.conditional_formatting.add(rng, ColorScaleRule(start_type="num", start_value=0, start_color="E8F5E9",
                                                  mid_type="num", mid_value=1, mid_color="FAB219",
                                                  end_type="max", end_color="D03B3B"))
formula_col(ws, 4, last, len(hm.columns) + 1, "Weeks with excursion (formula)",
            lambda r: f'=COUNTIF(B{r}:{L(len(hm.columns))}{r},">0")', "0")

# =============================================================== A_Excursions / trips / recall
ws = wb.create_sheet("A_Excursions")
title(ws, "Excursion episodes loaded by the two Phase-3 refreshes", "bi_trc.excursions (accumulating snapshot of the speed layer)")
ex = pg("""SELECT batch_label, start_ts, end_ts, asset_type, excursion_type, severity, status, location_label, carrier_name,
                  medicine, readings, round(duration_min::numeric) AS duration_min, round(peak_value::numeric, 2) AS peak_value,
                  limit_value, round(peak_dev::numeric, 2) AS peak_dev, packs_exposed, round(value_exposed_usd::numeric, 2) AS value_exposed_usd
           FROM bi_trc.excursions WHERE batch_label LIKE 'refresh_05%%' OR batch_label LIKE 'refresh_06%%' ORDER BY start_ts""")
last = table(ws, ex, 4, name="Excursions", fmt={"start_ts": "yyyy-mm-dd hh:mm", "end_ts": "yyyy-mm-dd hh:mm",
                                                 "value_exposed_usd": "#,##0", "packs_exposed": "#,##0"})
r = last + 2
kv(ws, r, "Episodes (formula)", f"=COUNTA(A5:A{last})", "0")
kv(ws, r + 1, "Critical share (formula)", f'=COUNTIF(F5:F{last},"Critical")/COUNTA(A5:A{last})', "0.0%")
kv(ws, r + 2, "In-transit episodes (formula)", f'=COUNTIF(D5:D{last},"Shipment")', "0")
kv(ws, r + 3, "Value exposed USD (formula)", f"=SUM(Q5:Q{last})", "#,##0")

ws = wb.create_sheet("A_Vehicle_Trips")
title(ws, "In-transit trips with an excursion — end-to-end trace", "bi_trc.vehicle_trips: batch/plant -> vehicle/carrier -> warehouse")
tr = pg("""SELECT t.dispatch_date, t.shipment_id, t.vehicle_id, t.carrier_name, t.transport_mode, t.plant_name, t.warehouse_id,
                  t.medicines, t.shipped_packs, round(t.goods_value_usd::numeric, 2) AS goods_value_usd, t.telemetry_readings,
                  round(t.min_temp_c::numeric, 2) AS min_temp_c, round(t.max_temp_c::numeric, 2) AS max_temp_c,
                  round(t.mkt_c::numeric, 2) AS mkt_c, round(t.excursion_minutes::numeric) AS excursion_minutes,
                  t.max_severity, t.cold_chain_status, t.otif
           FROM bi_trc.vehicle_trips t WHERE t.cold_chain_status LIKE 'Excursion%%' ORDER BY t.dispatch_date""")
last = table(ws, tr, 4, name="Trips", fmt={"dispatch_date": "yyyy-mm-dd", "goods_value_usd": "#,##0", "shipped_packs": "#,##0"},
             widths={"medicines": 34})
r = last + 2
kv(ws, r, "Reject candidates (formula)", f'=COUNTIF(Q5:Q{last},"Excursion - reject candidate")', "0")
kv(ws, r + 1, "Goods value under QA hold USD (formula)", f"=SUM(J5:J{last})", "#,##0")

ws = wb.create_sheet("A_Detection_Recall")
title(ws, "Excursion-detection recall on injected cold-chain scenarios",
      "Ground truth = generation_stats.json (iot_scenarios) of refresh 5 and 6; found = an episode on that logger within 3 h of the scenario start")
ev = pg("SELECT device_id, start_ts, severity, duration_min, peak_dev FROM trc_live.excursion_event")
ev["start_ts"] = pd.to_datetime(ev.start_ts, utc=True)
rec = []
for rid in (5, 6):
    lab = config.REFRESHES[rid]["label"]
    p = config.OVERSAMPLED_DIR / lab / "generation_stats.json"
    for sc in (json.loads(p.read_text()).get("iot_scenarios", []) if p.exists() else []):
        t = pd.Timestamp(sc["start"])
        hit = ev[(ev.device_id == sc["device_id"]) & ((ev.start_ts - t).abs() <= pd.Timedelta(hours=3))]
        rec.append({"refresh": lab, "scenario": sc["scenario"], "logger": sc["device_id"],
                    "where": sc.get("shipment_id") or sc.get("zone_id"), "start_utc": sc["start"], "readings": sc["readings"],
                    "injected_peak": sc.get("peak_above_max_c", sc.get("peak_above_limit")),
                    "detected": 1 if len(hit) else 0,
                    "severity_found": hit.severity.iloc[0] if len(hit) else None,
                    "minutes_found": float(hit.duration_min.iloc[0]) if len(hit) else None})
rec = pd.DataFrame(rec)
last = table(ws, rec, 4, name="Recall", widths={"scenario": 30})
r = last + 2
kv(ws, r, "Scenarios injected (formula)", f"=COUNTA(A5:A{last})", "0")
kv(ws, r + 1, "Detected (formula)", f"=SUM(H5:H{last})", "0")
kv(ws, r + 2, "Recall (formula)", f"=SUM(H5:H{last})/COUNTA(A5:A{last})", "0.0%")
ws.cell(row=r + 4, column=1, value=("Note: the recall table compares the scenarios in the committed oversampled files with the "
                                    "episodes in the database the workbook was built from; rebuild after running the refreshes.")
        ).font = Font(name=F, size=9, italic=True)

# =============================================================== B carrier sheets
ws = wb.create_sheet("B_Carrier_Scorecard")
title(ws, "Carrier x transport mode scorecard — all deliveries in the DWH", "bi_trc.carrier_monthly summed; every rate below is a formula")
cs = pg("""SELECT carrier_name, transport_mode, sum(shipments) AS shipments, sum(lines) AS lines, sum(otif_lines) AS otif_lines,
                  sum(on_time_lines) AS on_time_lines, sum(in_full_lines) AS in_full_lines, sum(shipped_packs) AS shipped_packs,
                  sum(damaged_packs) AS damaged_packs, round(sum(freight_cost_usd)::numeric, 2) AS freight_cost_usd,
                  round(sum(freight_cost_usd / nullif(freight_per_mile_usd, 0))::numeric, 0) AS miles,
                  sum(excursion_shipments) AS excursion_shipments, sum(monitored_shipments) AS monitored_shipments
           FROM bi_trc.carrier_monthly GROUP BY 1, 2 ORDER BY 1, 2""")
last = table(ws, cs, 4, name="Scorecard", fmt={"freight_cost_usd": "#,##0", "shipped_packs": "#,##0", "miles": "#,##0"})
formula_col(ws, 4, last, 14, "OTIF %", lambda r: f"=E{r}/D{r}", "0.0%")
formula_col(ws, 4, last, 15, "On time %", lambda r: f"=F{r}/D{r}", "0.0%")
formula_col(ws, 4, last, 16, "In full %", lambda r: f"=G{r}/D{r}", "0.0%")
formula_col(ws, 4, last, 17, "USD / pack", lambda r: f"=J{r}/H{r}", "0.0000")
formula_col(ws, 4, last, 18, "USD / mile", lambda r: f'=IF(K{r}=0,"",J{r}/K{r})', "0.000")
formula_col(ws, 4, last, 19, "Excursion rate", lambda r: f'=IF(M{r}=0,"",L{r}/M{r})', "0.00%")
formula_col(ws, 4, last, 20, "OTIF rank", lambda r: f"=RANK(N{r},N$5:N${last},0)", "0")
r = last + 2
kv(ws, r, "Network OTIF % (formula)", f"=SUM(E5:E{last})/SUM(D5:D{last})", "0.0%")
kv(ws, r + 1, "Network USD / pack (formula)", f"=SUM(J5:J{last})/SUM(H5:H{last})", "0.0000")
kv(ws, r + 2, "Freight spend USD (formula)", f"=SUM(J5:J{last})", "#,##0")

ws = wb.create_sheet("B_Carrier_Monthly")
title(ws, "Monthly OTIF % and freight cost per pack by carrier", "bi_trc.carrier_monthly (dispatch month), all modes of a carrier combined")
cm = pg("""SELECT month_start, carrier_name, sum(lines) AS lines, sum(otif_lines) AS otif_lines,
                  sum(freight_cost_usd) AS freight_usd, sum(shipped_packs) AS packs
           FROM bi_trc.carrier_monthly GROUP BY 1, 2 ORDER BY 1, 2""")
cm["otif_pct"] = 100 * cm.otif_lines / cm.lines
cm["usd_per_pack"] = cm.freight_usd / cm.packs
ot = cm.pivot(index="month_start", columns="carrier_name", values="otif_pct").round(1).reset_index()
last = table(ws, ot, 4, fmt={c: "0.0" for c in ot.columns[1:]} | {"month_start": "yyyy-mm"}, freeze=False)
chart(ws, "line", "OTIF % by carrier (monthly)", 4, last, 1, list(range(2, len(ot.columns) + 1)), f"{L(len(ot.columns) + 2)}4", "%",
      w=26, h=10)
r = last + 3
ws.cell(row=r, column=1, value="Freight cost per pack (USD)").font = Font(name=F, bold=True)
fp = cm.pivot(index="month_start", columns="carrier_name", values="usd_per_pack").round(4).reset_index()
last2 = table(ws, fp, r + 1, fmt={c: "0.0000" for c in fp.columns[1:]} | {"month_start": "yyyy-mm"}, freeze=False)
chart(ws, "line", "Freight USD per pack by carrier (monthly)", r + 1, last2, 1, list(range(2, len(fp.columns) + 1)),
      f"{L(len(fp.columns) + 2)}{r + 1}", "USD", w=26, h=10)

ws = wb.create_sheet("B_OTIF_Failures")
title(ws, "Lines that missed OTIF — exception reason x carrier", "bi_trc.shipment_lines WHERE NOT otif")
of = pg("""SELECT exception_reason, carrier_name, count(*) AS n FROM bi_trc.shipment_lines WHERE NOT otif GROUP BY 1, 2""")
pv = of.pivot(index="exception_reason", columns="carrier_name", values="n").fillna(0).astype(int).reset_index()
last = table(ws, pv, 4, freeze=False)
formula_col(ws, 4, last, len(pv.columns) + 1, "Total (formula)", lambda r: f"=SUM(B{r}:{L(len(pv.columns))}{r})", "0")
formula_col(ws, 4, last, len(pv.columns) + 2, "Share (formula)",
            lambda r: f"={L(len(pv.columns) + 1)}{r}/SUM(${L(len(pv.columns) + 1)}$5:${L(len(pv.columns) + 1)}${last})", "0.0%")
chart(ws, "bar", "OTIF failures by reason and carrier", 4, last, 1, list(range(2, len(pv.columns) + 1)), f"A{last + 3}", "lines",
      stacked=True)

# =============================================================== C validation
ws = wb.create_sheet("C_Validation")
title(ws, "Dynamic range validation — DWH decision vs device flag", "trc_live.reading_check (every validated reading) and trc_live.limits")
va = pg("""SELECT asset_type, validation, count(*) AS readings FROM trc_live.reading_check GROUP BY 1, 2 ORDER BY 1, 2""")
last = table(ws, va, 4, name="Validation", fmt={"readings": "#,##0"}, freeze=False)
formula_col(ws, 4, last, 4, "Share of logger type (formula)", lambda r: f"=C{r}/SUMIF(A$5:A${last},A{r},C$5:C${last})", "0.000%")
r = last + 3
ws.cell(row=r, column=1, value="Where each logger's validation range comes from").font = Font(name=F, bold=True)
ls = pg("""SELECT limit_source, asset_type, count(*) AS loggers, min(temp_min_c) AS min_c, max(temp_max_c) AS max_c,
                  sum((medicines > 1)::int) AS multi_sku_loggers FROM trc_live.limits GROUP BY 1, 2 ORDER BY 3 DESC""")
table(ws, ls, r + 1, name="Limits", freeze=False, widths={"limit_source": 44})

# =============================================================== micro-batches
ws = wb.create_sheet("Microbatch_Log")
title(ws, "2-minute micro-batches of the speed layer", "ops.trc_microbatch_log")
mb = pg("""SELECT microbatch_id, batch_labels, finished_at, readings, devices, temp_breaches, hum_breaches, suspect_readings,
                  out_of_order, missed_by_device, device_false_alarms, excursions_opened, excursions_closed, hours_upserted,
                  round(processing_s::numeric, 3) AS processing_s, backlog_rows FROM ops.trc_microbatch_log ORDER BY 1""")
last = table(ws, mb, 4, name="Microbatches", fmt={"finished_at": "yyyy-mm-dd hh:mm:ss", "readings": "#,##0", "backlog_rows": "#,##0"})
formula_col(ws, 4, last, 17, "Readings / s (formula)", lambda r: f"=D{r}/O{r}", "#,##0")
r = last + 2
kv(ws, r, "Readings processed (formula)", f"=SUM(D5:D{last})", "#,##0")
kv(ws, r + 1, "Overall throughput readings/s (formula)", f"=SUM(D5:D{last})/SUM(O5:O{last})", "#,##0")
kv(ws, r + 2, "Excursions opened (formula)", f"=SUM(L5:L{last})", "#,##0")

# =============================================================== mart rows / partitions / query perf
with duck(read_only=True) as con:
    mr = con.execute("""SELECT 'fact_sensor_reading' AS fact, loaded_batch AS batch_label, count(*) AS rows FROM trc.fact_sensor_reading GROUP BY ALL
                        UNION ALL SELECT 'fact_shipment_traceability', loaded_batch, count(*) FROM trc.fact_shipment_traceability GROUP BY ALL
                        UNION ALL SELECT 'fact_excursion_event', loaded_batch, count(*) FROM trc.fact_excursion_event GROUP BY ALL
                        ORDER BY 1, 2""").df()
    pl = con.execute("""SELECT loaded_at, event_month, batch_labels, rows_loaded, round(duration_s, 3) AS duration_s
                        FROM trc.etl_partition_log ORDER BY loaded_at, event_month""").df()
ws = wb.create_sheet("Mart_Rows")
title(ws, "Traceability mart rows per batch label", "DuckDB trc.* — history is appended by every refresh, never replaced")
last = table(ws, mr, 4, name="MartRows", fmt={"rows": "#,##0"})
r = last + 2
ws.cell(row=r, column=1, value="Total reading rows (formula)").font = Font(name=F, bold=True)
c = ws.cell(row=r, column=3, value=f'=SUMIF(A5:A{last},"fact_sensor_reading",C5:C{last})')
c.number_format, c.fill = "#,##0", KPI_FILL
ws = wb.create_sheet("Partitions")
title(ws, "fact_sensor_reading: one row per event-month partition loaded", "trc.etl_partition_log")
table(ws, pl, 4, name="Partitions", fmt={"loaded_at": "yyyy-mm-dd hh:mm:ss", "event_month": "yyyy-mm", "rows_loaded": "#,##0"})

ws = wb.create_sheet("Query_Perf")
title(ws, "Phase-3 query layer: baseline (fact scan) vs optimized (snapshot / aggregate)",
      "ops.query_log, dashboard LIKE 'TRC%' — medians over all runs")
qp = pg("""SELECT query_name, max(widget) AS widget,
                  percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE variant = 'baseline') AS baseline_ms,
                  percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE variant = 'optimized') AS optimized_ms,
                  count(*) AS executions, count(*) FILTER (WHERE status = 'FAILED') AS failed
           FROM ops.query_log WHERE dashboard LIKE 'TRC%%' GROUP BY 1 ORDER BY 1""")
last = table(ws, qp, 4, name="QueryPerf", fmt={"baseline_ms": "0.00", "optimized_ms": "0.00"}, widths={"widget": 60})
formula_col(ws, 4, last, 7, "Speed-up x (formula)", lambda r: f'=IF(OR(C{r}="",D{r}=""),"",C{r}/D{r})', "0.0")
r = last + 2
kv(ws, r, "Executions (formula)", f"=SUM(E5:E{last})", "#,##0")
kv(ws, r + 1, "Query error rate (formula)", f"=SUM(F5:F{last})/SUM(E5:E{last})", "0.00%")

# =============================================================== catalog + assumptions
ws = wb.create_sheet("Dashboard_Catalog")
title(ws, "TRC dashboard catalog", "Generated from grafana/trc_dashboards/*.json (scripts/dashboards/build_grafana_trc_dashboards.py)")
cat = []
for fjson in sorted((ROOT / "grafana" / "trc_dashboards").glob("*.json")):
    d = json.loads(fjson.read_text())
    for p in d["panels"]:
        if p["type"] != "row":
            cat.append((d["title"], p["type"], p["title"], p["targets"][0]["rawSql"][:400]))
table(ws, pd.DataFrame(cat, columns=["Dashboard", "Panel type", "Panel title", "SQL"]), 4, name="Catalog",
      widths={"Dashboard": 48, "Panel title": 52, "SQL": 110})

ws = wb.create_sheet("Assumptions")
title(ws, "Assumptions and metric definitions (Phase 3)")
assume = [
    ("Grain", "fact_sensor_reading = one validated IoT reading; fact_thermal_exposure_hourly = one logger x clock hour; fact_excursion_event = "
              "one episode; fact_shipment_traceability = one shipment line (03_manufacturer_delivery)."),
    ("Dynamic range", "A reading is validated against the medicine it protects, not the number the device sends: zone logger -> strictest range "
                      "(max of minima, min of maxima, min humidity) of all SKUs ever stocked in that zone (04_warehouse); transport logger -> strictest "
                      "range of the SKUs on its shipment's lines (03). A mixed cold/ambient load is bound by its cold-chain SKUs. Device payload limits "
                      "are only a fallback (zone never seen in the WMS / shipment not staged yet)."),
    ("Interval", "Each reading represents the minutes since the logger's previous reading, capped at 180 (zone loggers report every 3 h, transit loggers "
                 "hourly). A breach reading is assumed out of range for its whole interval (conservative)."),
    ("Excursion episode", "Consecutive breach readings of one logger; closes at the first in-range reading. Suspect readings and out-of-order "
                          "readings never open or extend an episode. State is carried between micro-batches (trc_live.device_state)."),
    ("Severity", "Critical = > 2 C (or > 10 %RH) beyond the limit or >= 6 h; Major = > 1 C (or > 5 %RH) or >= 2 h; Minor otherwise."),
    ("Cold-chain verdict", "Per shipment, from the telemetry inside dispatch .. actual delivery + 1 day: No telemetry | Intact | Excursion - QA review "
                           "(Minor/Major) | Excursion - reject candidate (any Critical)."),
    ("MKT", "Mean kinetic temperature = (dH/R) / -ln(mean(exp(-dH/(R*T)))) with dH/R = 10,000 K (ICH Q1A default)."),
    ("Exposed value", "In transit: shipped packs x wholesale price (SCD-2 version on the dispatch day). Zone: closing packs x price in that zone on the "
                      "excursion's start day (inv.fact_inventory_snapshot)."),
    ("OTIF", "Line-level: OnTimeDeliveryFlag and InFullDeliveryFlag of 03 (OTIFFlag = both). Rates = flagged lines / lines."),
    ("Freight efficiency", "USD per pack = freight / shipped packs; USD per 1,000 pack-miles = 1000 x freight / sum(packs x distance) "
                           "(distance-normalised, fair across road and air legs)."),
    ("Vehicle", "The dataset has no vehicle master: every transport logger is assumed to ride one trailer / ULD for one shipment; Dim_Vehicle inherits "
                "carrier, mode and refrigeration from that shipment."),
    ("Orphan telemetry", "Phase-1 refresh IoT (generator v1) re-used historic shipment IDs with shifted timestamps; such readings fall outside "
                         "the named shipment's transit window and are excluded from its verdict (counted as orphan_transit_readings)."),
    ("Refresh numbering", "Phase 3: 0 = base load (all history through 31 Dec 2026); 1 = 2027Q1; 2 = 2027Q2 (oversampling refresh_id 5 and 6)."),
    ("Scenario injection", "Refresh 5/6 IoT is resampled as whole logger trajectories and ~4% of shipments get a reefer failure, 3 zones an "
                           "HVAC fault and 1 zone a humidity fault (ground truth in generation_stats.json) - the base data has no in-transit excursions."),
    ("Live", "'Live' panels are anchored at the newest processed reading (the replayed stream clock), because the refresh quarters are synthetic future data."),
]
table(ws, pd.DataFrame(assume, columns=["Topic", "Assumption / definition"]), 3, widths={"Topic": 24, "Assumption / definition": 140},
      freeze=False)
for row in ws.iter_rows(min_row=4):
    for c in row:
        c.alignment = Alignment(wrap_text=True, vertical="top")

OUT.parent.mkdir(parents=True, exist_ok=True)
wb.save(OUT)
print("wrote", OUT.relative_to(ROOT))
