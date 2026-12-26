"""
Generates the Phase-2 BUSINESS-INTELLIGENCE dashboards (Inventory, Expiry & Replenishment) as Grafana JSON
(grafana/ier_dashboards/, provisioned into the "IER Business Intelligence" folder). Every panel reads the Postgres
`bi_inv` serving layer that the ier_bi_refresh DAG republishes after each inventory-mart refresh.

    python scripts/dashboards/build_grafana_ier_dashboards.py

  0  Inventory Overview & Refresh History
  A  Stockout vs Overstock Threshold Monitoring  (+ replenishment recommendations)
  B  Near-Expiry Risk Matrix  (30 / 60 / 90 days, financial at-risk value)
  C  FEFO Compliance Score per Warehouse  (WMS-reported vs strict, derived)
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_grafana_bi_dashboards import (BAR_H, BAR_V, DS, STAT_OPTS, TABLE, TEXT_STAT, TS, Board, bars, custom_var,  # noqa: E402
                                         q, series, stat, var)

OUT = Path(__file__).resolve().parents[2] / "grafana" / "ier_dashboards"
STATUS_COLORS = {"Stockout": "#d03b3b", "Below safety": "#eb6834", "Reorder": "#fab219", "Healthy": "#0ca30c",
                 "Overstock": "#6250d6", "On hold": "#9a9890"}
BAND_COLORS = {"<= 30 days": "#d03b3b", "31-60 days": "#eb6834", "61-90 days": "#fab219", "91-180 days": "#8ab4f8"}
WMS, STRICT = "#8ab4f8", "#2a78d6"


class IerBoard(Board):
    def json(self):
        j = super().json()
        j["tags"] = ["ier", "phase-2", "business-intelligence-inventory"]
        j["links"] = [{"title": "IER BI dashboards", "type": "dashboards", "tags": ["business-intelligence-inventory"],
                       "asDropdown": True, "includeVars": False, "keepTime": True},
                      {"title": "SDI BI dashboards (Phase 1)", "type": "dashboards", "tags": ["business-intelligence"],
                       "asDropdown": True},
                      {"title": "DE dashboards", "type": "dashboards", "tags": ["data-engineering"], "asDropdown": True}]
        j["annotations"]["list"][0]["target"]["rawSql"] = q(
            """SELECT data_from::timestamptz AS time, 'Phase-2 refresh ' || refresh_no || ' loaded: ' || latest_label AS text,
               'refresh' AS tags FROM bi_inv.refresh_log WHERE refresh_no > 0 AND data_from IS NOT NULL""")
        return j


def color_by(mapping: dict) -> list[dict]:
    return [{"matcher": {"id": "byName", "options": k}, "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": v}}]}
            for k, v in mapping.items()]


def status_cells(col: str) -> dict:
    return {"matcher": {"id": "byName", "options": col}, "properties": [
        {"id": "custom.cellOptions", "value": {"type": "color-background"}},
        {"id": "color", "value": {"mode": "fixed", "fixedColor": "transparent"}},
        {"id": "mappings", "value": [{"type": "value", "options": {
            k: {"color": v, "index": i} for i, (k, v) in enumerate(STATUS_COLORS.items())}}]}]}


def thr(col_regex: str, steps: list[tuple[float, str]], unit: str | None = None) -> dict:
    """Threshold-coloured cells: below the first step the cell keeps the normal background (0 is not 'risk')."""
    props = [{"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}},
             {"id": "color", "value": {"mode": "thresholds"}},
             {"id": "thresholds", "value": {"mode": "absolute", "steps": [{"color": "transparent", "value": None}] +
                                            [{"color": c, "value": v} for v, c in steps]}}]
    if unit:
        props.append({"id": "unit", "value": unit})
    return {"matcher": {"id": "byRegexp", "options": col_regex}, "properties": props}


RISK_PACKS = [(1, "#b8860b"), (2000, "#eb6834"), (10000, "#d03b3b")]
RISK_USD = [(1, "#b8860b"), (25000, "#eb6834"), (100000, "#d03b3b")]
FEFO_STEPS = [(0, "#d03b3b"), (85, "#eb6834"), (90, "#b8860b"), (95, "#0ca30c")]


def heat(col_regex: str, scheme: str = "continuous-YlRd", unit: str | None = None) -> dict:
    props = [{"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "gradient"}},
             {"id": "color", "value": {"mode": scheme}}]
    if unit:
        props.append({"id": "unit", "value": unit})
    return {"matcher": {"id": "byRegexp", "options": col_regex}, "properties": props}


VARS = [var("warehouse", "Warehouse", "SELECT DISTINCT warehouse_name FROM bi_inv.stock_daily"),
        var("tclass", "Therapeutic class", "SELECT DISTINCT therapeutic_class FROM bi_inv.stock_daily"),
        custom_var("cold", "Cold chain (Y/N)", ["Y", "N"])]
F = "warehouse_name IN (${warehouse:sqlstring}) AND therapeutic_class IN (${tclass:sqlstring}) AND cold_chain_flag IN (${cold:sqlstring})"
LAST = "(SELECT max(snapshot_date) FROM bi_inv.stock_daily)"
SD_LAST = f"FROM bi_inv.stock_daily WHERE snapshot_date = {LAST} AND {F}"
SD_T = f"FROM bi_inv.stock_daily WHERE $__timeFilter(snapshot_date) AND {F}"
EX = f"FROM bi_inv.expiry_lots WHERE {F}"
FE_F = "warehouse_name IN (${warehouse:sqlstring})"
FE_T = f"FROM bi_inv.fefo_monthly WHERE $__timeFilter(month_start) AND {FE_F}"


def freshness_row(b: Board):
    b.add("stat", "Refresh", """SELECT CASE WHEN refresh_no = 0 THEN 'Base load' ELSE 'Refresh ' || refresh_no END AS "Showing"
          FROM bi_inv.refresh_log ORDER BY refresh_no DESC LIMIT 1""", w=5, h=4, field_cfg=stat(color="#6250d6"),
          options=TEXT_STAT, desc="Phase 2: base load (history through Jun 2026), refresh 1 = 2026Q3, refresh 2 = 2026Q4.")
    b.add("stat", "Snapshot as of", """SELECT to_char(data_through, 'DD Mon YYYY') AS "Last snapshot day" FROM bi_inv.refresh_log
          ORDER BY refresh_no DESC LIMIT 1""", w=5, h=4, field_cfg=stat(color="#8ab4f8"), options=TEXT_STAT)
    b.add("stat", "Published", """SELECT to_char(published_at AT TIME ZONE 'UTC', 'DD Mon HH24:MI "UTC"') AS "Published"
          FROM bi_inv.refresh_log ORDER BY refresh_no DESC LIMIT 1""", w=5, h=4, field_cfg=stat(color="#8ab4f8"),
          options=TEXT_STAT, desc="When Airflow (ier_bi_refresh) last republished bi_inv.*. Dashboards poll every 30 s.")
    b.add("stat", "Lot-day snapshots in DWH", """SELECT snapshot_rows AS "fact_inventory_snapshot rows" FROM bi_inv.refresh_log
          ORDER BY refresh_no DESC LIMIT 1""", w=5, h=4, field_cfg=stat("short"), options=STAT_OPTS)
    b.add("stat", "Loads", """SELECT count(*) AS "Loads" FROM bi_inv.refresh_log""", w=4, h=4,
          field_cfg=stat("short", color="#6250d6"), options=STAT_OPTS, desc="Base load + every refresh so far (history is appended).")


KPI = """SELECT CASE WHEN refresh_no = 0 THEN 'Base (Jun 2026)' WHEN refresh_no = 1 THEN 'Refresh 1 (Sep 2026)'
                ELSE 'Refresh 2 (Dec 2026)' END AS "Load", {cols}
         FROM bi_inv.kpi_history WHERE segment = 'All' GROUP BY refresh_no ORDER BY refresh_no"""


def kcol(kpi: str, label: str, digits: int = 0) -> str:
    return f"""round(max(value) FILTER (WHERE kpi = '{kpi}')::numeric, {digits}) AS "{label}\""""


# ====================================================================== 0 overview
o = IerBoard("ier-bi-overview", "IER BI · 0 · Inventory Overview & Refresh History",
             "Phase 2 - Inventory, Expiry & Replenishment: what changed after each refresh", VARS)
freshness_row(o)
o.row("Position on the latest snapshot day (filters: warehouse, therapeutic class, cold chain)")
o.add("stat", "Stock on hand (packs)", f"""SELECT sum(closing_packs) AS "On hand" {SD_LAST}""", w=4, h=5,
      field_cfg=stat("short"), options=STAT_OPTS)
o.add("stat", "Stock value (wholesale)", f"""SELECT sum(stock_value_usd) AS "Value" {SD_LAST}""", w=4, h=5,
      field_cfg=stat("currencyUSD", 0), options=STAT_OPTS, desc="Closing packs x the wholesale price valid on that day (SCD-2).")
o.add("stat", "Stockouts (SKU x warehouse)", f"""SELECT count(*) FILTER (WHERE stock_status = 'Stockout') AS "Stockouts" {SD_LAST}""",
      w=4, h=5, field_cfg=stat("short", color=STATUS_COLORS["Stockout"]), options=STAT_OPTS,
      desc="No available stock while the SKU is still shipping out of that warehouse (trailing 28 days).")
o.add("stat", "Below safety stock", f"""SELECT count(*) FILTER (WHERE stock_status = 'Below safety') AS "Below safety" {SD_LAST}""",
      w=4, h=5, field_cfg=stat("short", color=STATUS_COLORS["Below safety"]), options=STAT_OPTS)
o.add("stat", "Overstocked (SKU x warehouse)", f"""SELECT count(*) FILTER (WHERE stock_status = 'Overstock') AS "Overstock" {SD_LAST}""",
      w=4, h=5, field_cfg=stat("short", color=STATUS_COLORS["Overstock"]), options=STAT_OPTS)
o.add("stat", "Value expiring within 90 days", f"""SELECT sum(exp_30_value_usd + exp_60_value_usd + exp_90_value_usd) AS "At risk" {SD_LAST}""",
      w=4, h=5, field_cfg=stat("currencyUSD", 0, color="#d03b3b"), options=STAT_OPTS)
o.add("timeseries", "Stock on hand and value at risk (daily)", f"""SELECT snapshot_date::timestamptz AS time,
      sum(closing_packs) AS "Stock on hand (packs)", sum(exp_30_packs + exp_60_packs + exp_90_packs) AS "Packs expiring <= 90 days"
      {SD_T} GROUP BY 1 ORDER BY 1""", w=16, h=9, fmt="time_series", field_cfg=series("short", fill=15,
      overrides=color_by({"Stock on hand (packs)": "#2a78d6", "Packs expiring <= 90 days": "#d03b3b"})), options=TS,
      desc="History is appended, never replaced. Red markers = first day each Phase-2 refresh added.")
o.add("piechart", "Stock status mix (latest day)", f"""SELECT {", ".join(f"count(*) FILTER (WHERE stock_status = '{k}') AS \"{k}\"" for k in STATUS_COLORS)}
      {SD_LAST}""", w=8, h=9, options={"pieType": "donut", "reduceOptions": {"values": False, "calcs": ["lastNotNull"]},
      "displayLabels": ["value"], "legend": {"showLegend": True, "displayMode": "table", "placement": "right", "values": ["value", "percent"]}},
      field_cfg={"defaults": {"unit": "short", "color": {"mode": "palette-classic"}}, "overrides": color_by(STATUS_COLORS)},
      desc="SKU x warehouse pairs that hold stock or still ship out (inactive pairs excluded).")
o.row("Headline KPIs after each refresh (bi_inv.kpi_history - frozen at every publish)")
o.add("barchart", "SKU x warehouse pairs by stock status", KPI.format(cols=", ".join(
      kcol(f"{k}_pairs", lbl) for k, lbl in (("stockout", "Stockout"), ("below_safety", "Below safety"), ("reorder", "Reorder"),
                                             ("healthy", "Healthy"), ("overstock", "Overstock")))), w=8, h=9,
      field_cfg=bars("short", overrides=color_by(STATUS_COLORS)), options={**BAR_V, "stacking": "normal", "xTickLabelRotation": 0})
o.add("barchart", "Expiry exposure: packs and value within 90 days", KPI.format(cols=", ".join([
      kcol("packs_expiring_90d", "Packs expiring <= 90 d"), kcol("at_risk_value_90d", "Value at risk (USD)")])), w=8, h=9,
      field_cfg=bars("short", overrides=color_by({"Packs expiring <= 90 d": "#eb6834", "Value at risk (USD)": "#d03b3b"})),
      options={**BAR_V, "xTickLabelRotation": 0})
o.add("barchart", "FEFO compliance, latest quarter of each load", KPI.format(cols=", ".join([
      kcol("fefo_wms_pct_latest_quarter", "WMS-reported %", 2), kcol("fefo_strict_pct_latest_quarter", "Strict (derived) %", 2)])),
      w=8, h=9, field_cfg={"defaults": {"unit": "percent", "decimals": 1, "min": 75, "max": 100, "color": {"mode": "palette-classic"}},
                          "overrides": color_by({"WMS-reported %": WMS, "Strict (derived) %": STRICT})},
      options={**BAR_V, "xTickLabelRotation": 0}, desc="Axis starts at 75 %.")
o.row("Refresh log and how the answers moved")
o.add("table", "Refresh log (bi_inv.refresh_log)", """SELECT refresh_no AS "#", latest_label AS "Newest batch",
      data_from AS "New snapshots from", data_through AS "Snapshot as of", snapshot_rows AS "Lot-day snapshots",
      shipment_rows AS "Shipment lines", production_rows AS "Production orders", stock_daily_rows AS "bi_inv.stock_daily rows",
      round(publish_seconds::numeric, 2) AS "Publish s", published_at AS "Published at"
      FROM bi_inv.refresh_log ORDER BY 1""", w=24, h=6, options=TABLE)
o.add("table", "KPI change refresh-over-refresh (all warehouses)", """WITH k AS (SELECT kpi, refresh_no, value FROM bi_inv.kpi_history WHERE segment = 'All')
      SELECT CASE kpi WHEN 'stock_on_hand_packs' THEN 'Stock on hand (packs)' WHEN 'stock_value_usd' THEN 'Stock value (USD)'
             WHEN 'stockout_pairs' THEN 'Stockouts (SKU x WH)' WHEN 'below_safety_pairs' THEN 'Below safety stock (SKU x WH)'
             WHEN 'reorder_pairs' THEN 'At reorder point (SKU x WH)' WHEN 'healthy_pairs' THEN 'Healthy (SKU x WH)'
             WHEN 'overstock_pairs' THEN 'Overstocked (SKU x WH)' WHEN 'packs_expiring_90d' THEN 'Packs expiring <= 90 days'
             WHEN 'at_risk_value_90d' THEN 'Value expiring <= 90 days (USD)' WHEN 'median_days_of_cover' THEN 'Median days of cover'
             WHEN 'fefo_wms_pct_latest_quarter' THEN 'FEFO % WMS-reported (latest quarter)'
             WHEN 'fefo_strict_pct_latest_quarter' THEN 'FEFO % strict (latest quarter)'
             WHEN 'expired_packs_latest_quarter' THEN 'Packs written off as expired (latest quarter)'
             WHEN 'shipped_packs_latest_quarter' THEN 'Packs shipped out (latest quarter)' ELSE kpi END AS "KPI",
             round(max(value) FILTER (WHERE refresh_no = 0)::numeric, 2) AS "Base (Jun 2026)",
             round(max(value) FILTER (WHERE refresh_no = 1)::numeric, 2) AS "Refresh 1 (Sep 2026)",
             round(max(value) FILTER (WHERE refresh_no = 2)::numeric, 2) AS "Refresh 2 (Dec 2026)"
      FROM k GROUP BY kpi ORDER BY 1""", w=24, h=12, options=TABLE)

# ====================================================================== A stockout vs overstock
a = IerBoard("ier-bi-stock", "IER BI · A · Stockout vs Overstock Threshold Monitoring",
             "Is every SKU in every regional warehouse between its safety stock and its maximum level?", VARS)
freshness_row(a)
a.row("Latest snapshot day: thresholds come from the master file (SafetyStockDays, lead time, review cycle)")
for st in ("Stockout", "Below safety", "Reorder", "Healthy", "Overstock"):
    a.add("stat", st if st != "Reorder" else "At reorder point", f"""SELECT count(*) FILTER (WHERE stock_status = '{st}') AS "{st}" {SD_LAST}""",
          w=4, h=5, field_cfg=stat("short", color=STATUS_COLORS[st]), options=STAT_OPTS)
a.add("stat", "Median days of cover", f"""SELECT round(percentile_cont(0.5) WITHIN GROUP (ORDER BY days_of_cover)::numeric, 1)
      AS "Days" {SD_LAST} AND days_of_cover IS NOT NULL""", w=4, h=5, field_cfg=stat("short", 1, color="#2a78d6"), options=STAT_OPTS,
      desc="Available packs / mean daily outbound of the last 28 days.")
a.add("barchart", "Stock status by warehouse (latest day)", f"""SELECT warehouse_name AS "Warehouse",
      {", ".join(f"count(*) FILTER (WHERE stock_status = '{s}') AS \"{s}\"" for s in STATUS_COLORS)}
      {SD_LAST} GROUP BY 1 ORDER BY 1""", w=10, h=10, field_cfg=bars("short", overrides=color_by(STATUS_COLORS)),
      options={**BAR_H, "stacking": "normal", "xTickLabelMaxLength": 32, "showValue": "never"})
a.add("timeseries", "SKU x warehouse pairs by status over time", f"""SELECT date_trunc('week', snapshot_date)::timestamptz AS time,
      stock_status AS metric, count(*)::numeric / 7 AS value {SD_T} AND stock_status <> 'On hold' GROUP BY 1, 2 ORDER BY 1""",
      w=14, h=10, fmt="time_series", field_cfg=series("short", draw="bars", fill=85, stack=True, decimals=1,
      overrides=color_by(STATUS_COLORS)), options=TS, desc="Weekly average number of SKU x warehouse pairs in each status.")
a.row("Thresholds vs actual (sum over the filtered SKUs)")
a.add("timeseries", "Available stock vs safety stock, reorder point and maximum level", f"""SELECT snapshot_date::timestamptz AS time,
      sum(available_packs) AS "Available", sum(safety_stock_packs) AS "Safety stock", sum(reorder_point_packs) AS "Reorder point",
      sum(max_stock_packs) AS "Max level", 2 * sum(max_stock_packs) AS "Overstock threshold (2 x max)"
      {SD_T} GROUP BY 1 ORDER BY 1""", w=16, h=10, fmt="time_series", field_cfg=series("short", fill=0, overrides=[
          *color_by({"Available": "#2a78d6", "Safety stock": "#d03b3b", "Reorder point": "#fab219", "Max level": "#0ca30c",
                     "Overstock threshold (2 x max)": "#6250d6"}),
          *[{"matcher": {"id": "byName", "options": k}, "properties": [{"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [8, 6]}}]}
            for k in ("Safety stock", "Reorder point", "Max level", "Overstock threshold (2 x max)")]]), options=TS,
      desc="Pick one warehouse and one therapeutic class to read a single SKU group's position against its thresholds.")
a.add("barchart", "Days of cover by warehouse (median, latest day)", f"""SELECT warehouse_name AS "Warehouse",
      round(percentile_cont(0.5) WITHIN GROUP (ORDER BY days_of_cover)::numeric, 1) AS "Median days of cover"
      {SD_LAST} AND days_of_cover IS NOT NULL GROUP BY 1 ORDER BY 2""", w=8, h=10, field_cfg=bars("short", 1, color="#2a78d6"),
      options={**BAR_H, "xTickLabelMaxLength": 32, "legend": {"showLegend": False}})
a.row("Replenishment recommendations and the status grid")
a.add("table", "Replenishment recommendations (latest day: below reorder point)", f"""SELECT warehouse_name AS "Warehouse",
      generic_name AS "Medicine", therapeutic_class AS "Class", stock_status AS "Status", available_packs AS "Available",
      round(safety_stock_packs) AS "Safety stock", round(reorder_point_packs) AS "Reorder point", days_of_cover AS "Days of cover",
      round(avg_daily_outbound::numeric, 1) AS "Outbound / day",
      greatest(round(max_stock_packs - available_packs), 0) AS "Suggested order (packs)"
      {SD_LAST} AND stock_status IN ('Stockout', 'Below safety', 'Reorder')
      ORDER BY CASE stock_status WHEN 'Stockout' THEN 0 WHEN 'Below safety' THEN 1 ELSE 2 END, days_of_cover NULLS FIRST""",
      w=24, h=11, options=TABLE, field_cfg={"defaults": {}, "overrides": [status_cells("Status"),
      heat("Suggested order.*", "continuous-BlPu")]},
      desc="Suggested order = maximum level - available (max level = outbound/day x (safety + lead time + review cycle days)).")
WH = [f"WH00{i}" for i in range(1, 7)]
a.add("table", "Status grid: medicine x warehouse (latest day)", f"""SELECT generic_name AS "Medicine", therapeutic_class AS "Class",
      {", ".join(f"max(stock_status) FILTER (WHERE warehouse_id = '{w}') AS \"{w}\"" for w in WH)}
      {SD_LAST} GROUP BY 1, 2 ORDER BY 1""", w=24, h=14, options=TABLE,
      field_cfg={"defaults": {}, "overrides": [status_cells(w) for w in WH]},
      desc="WH001 Northeast, WH002 Midwest, WH003 Southern, WH004 Western, WH005 Southeast, WH006 New England Cold Chain Hub.")

# ====================================================================== B near-expiry risk matrix
b = IerBoard("ier-bi-expiry", "IER BI · B · Near-Expiry Risk Matrix & Financial At-Risk Value",
             "Which stock will expire before it is sold, where is it, and what is it worth?", VARS)
freshness_row(b)
b.row("Latest snapshot day (bi_inv.expiry_lots: every lot with stock)")
for lbl, lo, hi, col in (("Expiring in <= 30 days", 0, 30, "#d03b3b"), ("Expiring in 31-60 days", 31, 60, "#eb6834"),
                         ("Expiring in 61-90 days", 61, 90, "#fab219")):
    b.add("stat", lbl + " (packs)", f"""SELECT coalesce(sum(closing_packs), 0) AS "Packs" {EX} AND days_to_expiry BETWEEN {lo} AND {hi}""",
          w=4, h=5, field_cfg=stat("short", color=col), options=STAT_OPTS)
b.add("stat", "Financial value at risk (<= 90 d)", f"""SELECT coalesce(sum(stock_value_usd), 0) AS "USD" {EX} AND days_to_expiry <= 90""",
      w=4, h=5, field_cfg=stat("currencyUSD", 0, color="#d03b3b"), options=STAT_OPTS,
      desc="Closing packs x wholesale price valid on the snapshot day (point-in-time SCD-2 price).")
b.add("stat", "Lots below min. remaining shelf life", f"""SELECT count(*) FILTER (WHERE below_min_shelf_life) AS "Lots" {EX}""",
      w=4, h=5, field_cfg=stat("short", color="#eb6834"), options=STAT_OPTS,
      desc="Days to expiry < MinimumRemainingShelfLifeDays of the master file: customers will not accept these lots.")
b.add("stat", "Expired packs written off (time range)", f"""SELECT sum(expired_packs) AS "Packs" {SD_T}""", w=4, h=5,
      field_cfg=stat("short", color="#9a9890"), options=STAT_OPTS)
BANDS = [("<= 30 days", 0, 30), ("31-60 days", 31, 60), ("61-90 days", 61, 90), ("91-180 days", 91, 180)]
b.add("table", "Risk matrix: warehouse x days-to-expiry band (packs | value USD)", f"""SELECT warehouse_name AS "Warehouse",
      {", ".join(f"coalesce(sum(closing_packs) FILTER (WHERE days_to_expiry BETWEEN {lo} AND {hi}), 0) AS \"{lbl} packs\"" for lbl, lo, hi in BANDS)},
      {", ".join(f"round(coalesce(sum(stock_value_usd) FILTER (WHERE days_to_expiry BETWEEN {lo} AND {hi}), 0)::numeric) AS \"{lbl} USD\"" for lbl, lo, hi in BANDS)},
      sum(closing_packs) AS "All stock packs"
      {EX} GROUP BY 1 ORDER BY 1""", w=24, h=8, options=TABLE,
      field_cfg={"defaults": {}, "overrides": [thr(".* days packs$", RISK_PACKS), thr(".* USD$", RISK_USD, "currencyUSD"),
                                               {"matcher": {"id": "byName", "options": "All stock packs"},
                                                "properties": [{"id": "custom.cellOptions", "value": {"type": "auto"}}]}]})
b.add("table", "Risk matrix: therapeutic class x band (value USD)", f"""SELECT therapeutic_class AS "Therapeutic class",
      {", ".join(f"round(coalesce(sum(stock_value_usd) FILTER (WHERE days_to_expiry BETWEEN {lo} AND {hi}), 0)::numeric) AS \"{lbl}\"" for lbl, lo, hi in BANDS)},
      round(sum(stock_value_usd)::numeric) AS "All stock"
      {EX} GROUP BY 1 HAVING sum(stock_value_usd) FILTER (WHERE days_to_expiry <= 180) > 0 ORDER BY 2 DESC, 3 DESC""", w=12, h=10,
      options=TABLE, field_cfg={"defaults": {"unit": "currencyUSD"}, "overrides": [thr("^(<=|31|61|91).*", RISK_USD)]})
b.add("barchart", "Stock by days-to-expiry band and warehouse (packs)", f"""SELECT band_label AS "Band",
      {", ".join(f"sum(closing_packs) FILTER (WHERE warehouse_id = '{w}') AS \"{w}\"" for w in WH)}
      {EX} GROUP BY band_label, band_sort ORDER BY band_sort""", w=12, h=10, field_cfg=bars("short"),
      options={**BAR_V, "stacking": "normal", "xTickLabelRotation": 0, "showValue": "never"})
b.row("History: how much value was at risk, and what was actually lost")
b.add("timeseries", "Value expiring within 30 / 60 / 90 days (daily)", f"""SELECT snapshot_date::timestamptz AS time,
      sum(exp_30_value_usd) AS "<= 30 days", sum(exp_60_value_usd) AS "31-60 days", sum(exp_90_value_usd) AS "61-90 days"
      {SD_T} GROUP BY 1 ORDER BY 1""", w=16, h=10, fmt="time_series",
      field_cfg=series("currencyUSD", fill=60, stack=True, overrides=color_by(BAND_COLORS)), options=TS)
b.add("barchart", "Packs written off as expired, per quarter", f"""SELECT to_char(date_trunc('quarter', snapshot_date), 'YYYY "Q"Q') AS "Quarter",
      sum(expired_packs) AS "Expired packs", sum(damaged_packs) AS "Damaged packs" {SD_T} GROUP BY 1 ORDER BY 1""", w=8, h=10,
      field_cfg=bars("short", overrides=color_by({"Expired packs": "#d03b3b", "Damaged packs": "#9a9890"})),
      options={**BAR_V, "stacking": "normal"})
b.add("table", "Lots closest to expiry (drill-through to batch and plant)", f"""SELECT warehouse_lot_id AS "Lot", warehouse_name AS "Warehouse",
      zone_type AS "Zone", generic_name AS "Medicine", production_batch_id AS "Batch", plant_name AS "Plant", to_char(expiry_date, 'YYYY-MM-DD') AS "Expiry",
      days_to_expiry AS "Days left", band_label AS "Band", closing_packs AS "Packs", round(stock_value_usd::numeric, 0) AS "Value USD",
      CASE WHEN below_min_shelf_life THEN 'Below minimum' ELSE 'OK' END AS "Shelf life vs customer minimum"
      {EX} ORDER BY days_to_expiry LIMIT 25""", w=24, h=11, options=TABLE, field_cfg={"defaults": {}, "overrides": [
          thr("Days left", [(0, "#d03b3b"), (31, "#eb6834"), (61, "#b8860b"), (91, "#3d6fb0")]),
          {"matcher": {"id": "byName", "options": "Shelf life vs customer minimum"}, "properties": [
              {"id": "custom.cellOptions", "value": {"type": "color-text"}},
              {"id": "mappings", "value": [{"type": "value", "options": {"Below minimum": {"color": "#eb6834", "index": 0},
                                                                        "OK": {"color": "#0ca30c", "index": 1}}}]}]}]})

# ====================================================================== C FEFO compliance
c = IerBoard("ier-bi-fefo", "IER BI · C · FEFO Compliance Score per Warehouse",
             "Is the oldest-expiring stock picked first? WMS-reported flag vs a strict check derived from the snapshots",
             [VARS[0]])
freshness_row(c)
c.row("Score over the selected time range. Strict = no pick from a lot while an earlier-expiring lot of the same SKU in the same warehouse still had available stock")
c.add("stat", "FEFO score, WMS-reported", f"""SELECT round(100.0 * sum(flag_compliant_lot_days) / nullif(sum(pick_lot_days), 0), 2) AS "Score" {FE_T}""",
      w=6, h=5, field_cfg=stat("percent", 2, color=WMS), options=STAT_OPTS,
      desc="Share of picked lot-days with FEFOComplianceFlag = Y in the warehouse system.")
c.add("stat", "FEFO score, strict (derived)", f"""SELECT round(100.0 - 100.0 * sum(strict_violation_lot_days) / nullif(sum(pick_lot_days), 0), 2) AS "Score" {FE_T}""",
      w=6, h=5, field_cfg=stat("percent", 2, thresholds=[(None, "#d03b3b"), (85, "#fab219"), (95, "#0ca30c")]), options=STAT_OPTS)
c.add("stat", "Picked lot-days analysed", f"""SELECT sum(pick_lot_days) AS "Lot-days" {FE_T}""", w=6, h=5, field_cfg=stat("short"), options=STAT_OPTS)
c.add("stat", "Strict FEFO violations", f"""SELECT sum(strict_violation_lot_days) AS "Violations" {FE_T}""", w=6, h=5,
      field_cfg=stat("short", color="#d03b3b"), options=STAT_OPTS)
c.add("barchart", "FEFO compliance score per warehouse", f"""SELECT warehouse_name AS "Warehouse",
      round(100.0 * sum(flag_compliant_lot_days) / sum(pick_lot_days), 2) AS "WMS-reported %",
      round(100.0 - 100.0 * sum(strict_violation_lot_days) / sum(pick_lot_days), 2) AS "Strict (derived) %"
      {FE_T} GROUP BY 1 ORDER BY 3""", w=12, h=11,
      field_cfg={"defaults": {"unit": "percent", "decimals": 1, "min": 75, "max": 100, "color": {"mode": "palette-classic"}},
                 "overrides": color_by({"WMS-reported %": WMS, "Strict (derived) %": STRICT})},
      options={**BAR_H, "xTickLabelMaxLength": 32}, desc="Axis starts at 75 %. Sorted by the strict score, worst first.")
c.add("timeseries", "Strict FEFO score per month, by warehouse", f"""SELECT month_start::timestamptz AS time, warehouse_name AS metric,
      fefo_strict_score_pct AS value {FE_T} ORDER BY 1""", w=12, h=11, fmt="time_series",
      field_cfg=series("percent", fill=0, decimals=1), options=TS)
c.row("Where the gap comes from")
c.add("timeseries", "All warehouses: WMS-reported vs strict FEFO per month", f"""SELECT month_start::timestamptz AS time,
      round(100.0 * sum(flag_compliant_lot_days) / sum(pick_lot_days), 2) AS "WMS-reported %",
      round(100.0 - 100.0 * sum(strict_violation_lot_days) / sum(pick_lot_days), 2) AS "Strict (derived) %"
      {FE_T} GROUP BY 1 ORDER BY 1""", w=12, h=10, fmt="time_series",
      field_cfg=series("percent", fill=10, decimals=1, overrides=color_by({"WMS-reported %": WMS, "Strict (derived) %": STRICT})), options=TS)
c.add("table", "Strict FEFO score: warehouse x year", f"""SELECT warehouse_name AS "Warehouse",
      {", ".join(f"round(100.0 - 100.0 * sum(strict_violation_lot_days) FILTER (WHERE extract(year FROM month_start) = {y}) / nullif(sum(pick_lot_days) FILTER (WHERE extract(year FROM month_start) = {y}), 0), 1) AS \"{y}\"" for y in range(2023, 2027))}
      {FE_T} GROUP BY 1 ORDER BY 1""", w=12, h=10, options=TABLE,
      field_cfg={"defaults": {"unit": "percent"}, "overrides": [thr("^20", FEFO_STEPS, "percent")]})
c.add("table", "SKUs with the most strict FEFO violations", f"""SELECT warehouse_name AS "Warehouse", generic_name AS "Medicine",
      sum(pick_lots) AS "Picked lot-days", sum(fefo_strict_violations) AS "Strict violations",
      round(100.0 - 100.0 * sum(fefo_strict_violations) / nullif(sum(pick_lots), 0), 1) AS "Strict %",
      sum(fefo_flag_violations) AS "WMS flag = N"
      FROM bi_inv.stock_daily WHERE $__timeFilter(snapshot_date) AND {FE_F} GROUP BY 1, 2 HAVING sum(pick_lots) > 0
      ORDER BY 4 DESC LIMIT 20""", w=24, h=11, options=TABLE,
      field_cfg={"defaults": {}, "overrides": [thr("Strict violations", [(1, "#b8860b"), (300, "#eb6834"), (700, "#d03b3b")]),
                                         thr("Strict %", FEFO_STEPS, "percent")]})

BOARDS = (o, a, b, c)

if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for board in BOARDS:
        (OUT / f"{board.uid}.json").write_text(json.dumps(board.json(), indent=2))
        print("wrote", board.uid, sum(p["type"] != "row" for p in board.panels), "panels")
