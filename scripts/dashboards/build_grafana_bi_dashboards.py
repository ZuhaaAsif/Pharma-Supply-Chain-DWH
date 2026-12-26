"""
Generates the Milestone-2 BUSINESS-INTELLIGENCE dashboards as Grafana JSON (grafana/bi_dashboards/,
provisioned automatically into the "SDI Business Intelligence" folder). Every panel reads the
Postgres `bi` serving layer that the sdi_bi_refresh DAG republishes after each mart refresh.

    python scripts/dashboards/build_grafana_bi_dashboards.py

  0  BI Overview & Refresh History  - what changed after each refresh (home dashboard)
  A  Hospital Forecast vs Actual    - forecast/actual consumption ratio, unfulfilled demand
  B  Channel Revenue & Margin       - Retail vs Hospital vs E-commerce revenue split + gross margin
  C  Fast vs Slow Movers            - top/bottom-10 cold-chain medicines by therapeutic class
"""
from __future__ import annotations

import json
from pathlib import Path

OUT = Path(__file__).resolve().parents[2] / "grafana" / "bi_dashboards"
DS = {"type": "grafana-postgresql-datasource", "uid": "sdi-postgres"}
# same categorical palette as the DE dashboards; channel colours are fixed so they read the same everywhere
CHANNEL_COLORS = {"Retail": "#2a78d6", "Hospital": "#eb6834", "E-commerce": "#1baf7a"}
GOOD, WARN, BAD = "#0ca30c", "#fab219", "#d03b3b"


def q(sql: str) -> str:
    return " ".join(sql.split())


class Board:
    def __init__(self, uid, title, description, variables=(), time_from="2023-01-01T00:00:00.000Z",
                 time_to="2026-12-31T23:59:59.000Z"):
        self.uid, self.title, self.description = uid, title, description
        self.variables, self.time_from, self.time_to = list(variables), time_from, time_to
        self.panels, self.y, self.id, self.cx, self.row_h = [], 0, 1, 0, 0

    def row(self, title):
        self._newline()
        self.panels.append({"id": self.id, "type": "row", "title": title, "collapsed": False, "panels": [],
                            "gridPos": {"h": 1, "w": 24, "x": 0, "y": self.y}})
        self.id += 1
        self.y += 1

    def _newline(self):
        if self.cx:
            self.y += self.row_h
            self.cx, self.row_h = 0, 0

    def add(self, ptype, title, sql, w=12, h=8, fmt="table", desc="", field_cfg=None, options=None, transformations=None):
        if self.cx + w > 24:
            self._newline()
        p = {"id": self.id, "type": ptype, "title": title, "description": desc, "datasource": DS,
             "gridPos": {"h": h, "w": w, "x": self.cx, "y": self.y},
             "targets": [{"refId": "A", "datasource": DS, "editorMode": "code", "format": fmt, "rawQuery": True,
                          "rawSql": q(sql)}],
             "fieldConfig": field_cfg or {"defaults": {}, "overrides": []}, "options": options or {}}
        if transformations:
            p["transformations"] = transformations
        self.panels.append(p)
        self.id += 1
        self.cx += w
        self.row_h = max(self.row_h, h)
        return p

    def json(self):
        return {"uid": self.uid, "title": self.title, "description": self.description,
                "tags": ["sdi", "business-intelligence"], "timezone": "utc", "schemaVersion": 39, "version": 1,
                "editable": True, "refresh": "30s", "liveNow": False,
                "time": {"from": self.time_from, "to": self.time_to},
                "links": [{"title": "SDI BI dashboards", "type": "dashboards", "tags": ["business-intelligence"],
                           "asDropdown": True, "includeVars": False, "keepTime": True},
                          {"title": "DE dashboards", "type": "dashboards", "tags": ["data-engineering"],
                           "asDropdown": True}],
                "annotations": {"list": [{
                    "name": "Refreshes", "enable": True, "iconColor": "#e34948", "datasource": DS,
                    "target": {"refId": "Anno", "editorMode": "code", "format": "table", "rawQuery": True,
                               "rawSql": q("""SELECT data_from::timestamptz AS time, 'Refresh ' || refresh_no || ' loaded: ' ||
                                              latest_label AS text, 'refresh' AS tags FROM bi.refresh_log
                                              WHERE refresh_no > 0 AND data_from IS NOT NULL""")}}]},
                "templating": {"list": self.variables}, "panels": self.panels}


def var(name, label, sql, multi=True):
    return {"name": name, "label": label, "type": "query", "datasource": DS, "multi": multi, "includeAll": True,
            "current": {"text": "All", "value": "$__all"}, "refresh": 2, "sort": 1, "query": q(sql),
            "definition": q(sql)}


def custom_var(name, label, values):
    opts = [{"text": v, "value": v, "selected": False} for v in values]
    return {"name": name, "label": label, "type": "custom", "multi": True, "includeAll": True,
            "current": {"text": "All", "value": "$__all"}, "query": ",".join(values), "options": opts}


def stat(unit="none", decimals=None, color="#2a78d6", thresholds=None):
    d = {"color": {"mode": "fixed", "fixedColor": color}, "unit": unit}
    if decimals is not None:
        d["decimals"] = decimals
    if thresholds:
        d["color"] = {"mode": "thresholds"}
        d["thresholds"] = {"mode": "absolute", "steps": [{"color": c, "value": v} for v, c in thresholds]}
    return {"defaults": d, "overrides": []}


def channel_overrides():
    return [{"matcher": {"id": "byName", "options": k},
             "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": v}}]} for k, v in CHANNEL_COLORS.items()]


def series(unit="none", draw="line", fill=10, stack=False, decimals=None, overrides=None):
    d = {"unit": unit, "color": {"mode": "palette-classic"},
         "custom": {"lineWidth": 2, "fillOpacity": fill, "drawStyle": draw, "pointSize": 5, "showPoints": "auto",
                    "barAlignment": 0, "stacking": {"mode": "normal" if stack else "none", "group": "A"}}}
    if decimals is not None:
        d["decimals"] = decimals
    return {"defaults": d, "overrides": overrides or []}


def bars(unit="none", decimals=None, color=None, overrides=None):
    d = {"unit": unit, "color": {"mode": "fixed", "fixedColor": color} if color else {"mode": "palette-classic"}}
    if decimals is not None:
        d["decimals"] = decimals
    return {"defaults": d, "overrides": overrides or []}


STAT_OPTS = {"reduceOptions": {"calcs": ["lastNotNull"], "values": False, "fields": ""}, "colorMode": "value",
             "graphMode": "none", "textMode": "value_and_name", "justifyMode": "center", "wideLayout": True}
TEXT_STAT = {**STAT_OPTS, "reduceOptions": {"calcs": ["lastNotNull"], "values": False, "fields": "/.*/"},
             "textMode": "value", "text": {"valueSize": 30}}
LEGEND = {"showLegend": True, "displayMode": "list", "placement": "bottom"}
TS = {"legend": LEGEND, "tooltip": {"mode": "multi", "sort": "desc"}}
BAR_H = {"orientation": "horizontal", "showValue": "auto", "barWidth": 0.7, "groupWidth": 0.75, "legend": LEGEND,
         "tooltip": {"mode": "multi"}, "barRadius": 0.05, "xTickLabelMaxLength": 28}
BAR_V = {**BAR_H, "orientation": "vertical", "xTickLabelRotation": -35, "xTickLabelMaxLength": 22}
TABLE = {"showHeader": True, "cellHeight": "sm", "footer": {"show": False}}

T = "$__timeFilter(month_start)"
SALES_F = f"{T} AND channel_group IN (${{channel:sqlstring}}) AND census_region IN (${{region:sqlstring}}) " \
          f"AND disease_category IN (${{category:sqlstring}})"
HOSP_F = f"{T} AND hospital_type IN (${{htype:sqlstring}}) AND census_region IN (${{region:sqlstring}}) " \
         f"AND disease_category IN (${{category:sqlstring}})"
MOVER_F = f"channel_group IN (${{channel:sqlstring}}) AND therapeutic_class IN (${{tclass:sqlstring}}) " \
          f"AND cold_chain_flag IN (${{cold:sqlstring}}) AND disease_category IN (${{category:sqlstring}})"


def freshness_row(b: Board):
    """Every BI dashboard opens with the same 'which refresh am I looking at' strip."""
    b.add("stat", "Refresh", """SELECT CASE WHEN refresh_no = 0 THEN 'Base load' ELSE 'Refresh ' || refresh_no END AS "Showing"
          FROM bi.refresh_log ORDER BY refresh_no DESC LIMIT 1""", w=5, h=4,
          field_cfg=stat(color="#6250d6"), options=TEXT_STAT, desc="Latest refresh published to the BI serving layer.")
    b.add("stat", "Data through", """SELECT to_char(data_through, 'DD Mon YYYY') AS "Last sale date" FROM bi.refresh_log
          ORDER BY refresh_no DESC LIMIT 1""", w=5, h=4, field_cfg=stat(color="#8ab4f8"), options=TEXT_STAT)
    b.add("stat", "Published", """SELECT to_char(published_at AT TIME ZONE 'UTC', 'DD Mon HH24:MI "UTC"') AS "Published"
          FROM bi.refresh_log ORDER BY refresh_no DESC LIMIT 1""", w=5, h=4, field_cfg=stat(color="#8ab4f8"),
          options=TEXT_STAT, desc="When Airflow (sdi_bi_refresh) last republished bi.*. Dashboards poll every 30 s.")
    b.add("stat", "Sales transactions in DWH", """SELECT fact_sales_rows AS "fact_sales rows" FROM bi.refresh_log
          ORDER BY refresh_no DESC LIMIT 1""", w=5, h=4, field_cfg=stat("short"), options=STAT_OPTS)
    b.add("stat", "Batches", """SELECT count(*) AS "Loads" FROM bi.refresh_log""", w=4, h=4,
          field_cfg=stat("short", color="#6250d6"), options=STAT_OPTS, desc="Base load + every refresh so far (history is appended).")


SALES_VARS = [var("channel", "Channel", "SELECT DISTINCT channel_group FROM bi.sales_monthly"),
              var("region", "Region", "SELECT DISTINCT census_region FROM bi.sales_monthly"),
              var("category", "Disease category", "SELECT DISTINCT disease_category FROM bi.sales_monthly")]

# ====================================================================== 0 overview & refresh history
o = Board("sdi-bi-overview", "SDI BI · 0 · Overview & Refresh History",
          "What the business sees after every DWH refresh - base load, refresh 1 (2026Q1), refresh 2 (2026Q2)")
freshness_row(o)
o.row("Headline KPIs after each refresh (bi.kpi_history - frozen at every publish)")
KPI_BY_REFRESH = """SELECT CASE WHEN refresh_no = 0 THEN 'Base' ELSE 'Refresh ' || refresh_no END AS "Load", {cols}
                    FROM bi.kpi_history WHERE {where} GROUP BY refresh_no ORDER BY refresh_no"""
o.add("barchart", "Cumulative net revenue in the DWH (USD)", KPI_BY_REFRESH.format(
      cols="""max(value) FILTER (WHERE segment='Retail') AS "Retail", max(value) FILTER (WHERE segment='Hospital') AS "Hospital",
              max(value) FILTER (WHERE segment='E-commerce') AS "E-commerce\"""", where="kpi='net_sales'"),
      w=8, h=9, field_cfg=bars("currencyUSD", overrides=channel_overrides()), options={**BAR_V, "stacking": "normal", "xTickLabelRotation": 0},
      desc="History is appended, never replaced: each refresh adds a new quarter on top of 2023-2025.")
o.add("barchart", "Net revenue of the newest 3 months, by channel", KPI_BY_REFRESH.format(
      cols="""max(value) FILTER (WHERE segment='Retail') AS "Retail", max(value) FILTER (WHERE segment='Hospital') AS "Hospital",
              max(value) FILTER (WHERE segment='E-commerce') AS "E-commerce\"""", where="kpi='net_sales_latest_window'"),
      w=8, h=9, field_cfg=bars("currencyUSD", overrides=channel_overrides()), options={**BAR_V, "xTickLabelRotation": 0},
      desc="Base = Oct-Dec 2025, Refresh 1 = Jan-Mar 2026, Refresh 2 = Apr-Jun 2026.")
o.add("barchart", "Hospital service: fill rate % and actual / forecast", KPI_BY_REFRESH.format(
      cols="""round(max(value) FILTER (WHERE kpi='fill_rate_pct')::numeric, 2) AS "Fill rate %",
              round(100 * max(value) FILTER (WHERE kpi='actual_to_forecast')::numeric, 2) AS "Actual / forecast %\"""",
      where="kpi IN ('fill_rate_pct','actual_to_forecast')"),
      w=8, h=9, field_cfg=bars("percent", 2), options={**BAR_V, "xTickLabelRotation": 0})
o.row("Refresh log and how the answers moved")
o.add("table", "Refresh log (bi.refresh_log)", """SELECT refresh_no AS "#", latest_label AS "Newest batch",
      data_from AS "New data from", data_through AS "Data through", fact_sales_rows AS "fact_sales rows",
      fact_hospital_rows AS "fact_hospital rows", sales_monthly_rows AS "bi.sales_monthly rows",
      round(publish_seconds::numeric, 2) AS "Publish s", published_at AS "Published at"
      FROM bi.refresh_log ORDER BY 1""", w=24, h=6, options=TABLE)
o.add("table", "Top-10 fast movers after each refresh (newest 3 months)", """SELECT rank_no AS "Rank",
      max(generic_name) FILTER (WHERE refresh_no = 0) AS "Base (Q4 2025)",
      max(generic_name) FILTER (WHERE refresh_no = 1) AS "Refresh 1 (Q1 2026)",
      max(generic_name) FILTER (WHERE refresh_no = 2) AS "Refresh 2 (Q2 2026)"
      FROM bi.top_movers_history WHERE tier = 'fast' GROUP BY 1 ORDER BY 1""", w=12, h=13, options=TABLE,
      desc="Seasonality is visible: the ranking re-orders as each new quarter lands.")
o.add("table", "KPI change refresh-over-refresh", """WITH k AS (SELECT kpi, refresh_no, value FROM bi.kpi_history WHERE segment = 'All')
      SELECT CASE kpi WHEN 'net_sales' THEN 'Net revenue (cumulative, USD)' WHEN 'gm_pct' THEN 'Gross margin %'
             WHEN 'units' THEN 'Units sold (cumulative)' WHEN 'txns' THEN 'Transactions (cumulative)'
             WHEN 'net_sales_latest_window' THEN 'Net revenue, newest 3 months' WHEN 'actual_to_forecast' THEN 'Actual / forecast ratio'
             WHEN 'unfulfilled_packs' THEN 'Unfulfilled packs (cumulative)' WHEN 'stockout_days' THEN 'Stockout days (cumulative)'
             WHEN 'fill_rate_pct' THEN 'Fill rate %' ELSE 'Unfulfilled packs, newest 3 months' END AS "KPI",
             round(max(value) FILTER (WHERE refresh_no = 0)::numeric, 3) AS "Base",
             round(max(value) FILTER (WHERE refresh_no = 1)::numeric, 3) AS "Refresh 1",
             round(max(value) FILTER (WHERE refresh_no = 2)::numeric, 3) AS "Refresh 2"
      FROM k GROUP BY kpi ORDER BY 1""", w=12, h=13, options=TABLE)

# ====================================================================== A hospital forecast vs actual
HOSP_VARS = [var("htype", "Hospital type", "SELECT DISTINCT hospital_type FROM bi.hospital_monthly"),
             var("region", "Region", "SELECT DISTINCT census_region FROM bi.hospital_monthly"),
             var("category", "Disease category", "SELECT DISTINCT disease_category FROM bi.hospital_monthly")]
a = Board("sdi-bi-hospital", "SDI BI · A · Hospital Forecast vs Actual & Unfulfilled Demand",
          "Are hospitals consuming what they forecast, and where is demand going unmet?", HOSP_VARS)
freshness_row(a)
a.row("Forecast accuracy and service level (filters: time range, hospital type, region, disease category)")
H = f"FROM bi.hospital_monthly WHERE {HOSP_F}"
a.add("stat", "Actual / forecast ratio", f"""SELECT round(sum(consumed_packs)::numeric / nullif(sum(forecast_packs), 0), 3) AS "Ratio" {H}""",
      w=4, h=5, field_cfg=stat(decimals=3, thresholds=[(None, BAD), (0.9, WARN), (0.95, GOOD), (1.05, WARN), (1.1, BAD)]),
      options=STAT_OPTS, desc="Consumed / forecast packs. 1.00 = perfect forecast; below = over-forecast, above = under-forecast.")
a.add("stat", "Forecast packs", f"""SELECT sum(forecast_packs) AS "Forecast" {H}""", w=4, h=5, field_cfg=stat("short"), options=STAT_OPTS)
a.add("stat", "Consumed packs", f"""SELECT sum(consumed_packs) AS "Consumed" {H}""", w=4, h=5, field_cfg=stat("short"), options=STAT_OPTS)
a.add("stat", "Unfulfilled packs", f"""SELECT sum(unfulfilled_packs) AS "Unfulfilled" {H}""", w=4, h=5,
      field_cfg=stat("short", color="#e34948"), options=STAT_OPTS)
a.add("stat", "Fill rate (received / requested)", f"""SELECT round(100 * sum(received_packs)::numeric / nullif(sum(requested_packs), 0), 2) AS "Fill %" {H}""",
      w=4, h=5, field_cfg=stat("percent", 2, thresholds=[(None, BAD), (90, WARN), (97, GOOD)]), options=STAT_OPTS)
a.add("stat", "Stockout days", f"""SELECT sum(stockout_days) AS "Stockout days" {H}""", w=4, h=5,
      field_cfg=stat("short", color="#e34948"), options=STAT_OPTS)
a.add("timeseries", "Forecast vs consumed packs per month", f"""SELECT month_start::timestamptz AS time,
      sum(forecast_packs) AS "Forecast", sum(consumed_packs) AS "Consumed", sum(unfulfilled_packs) AS "Unfulfilled" {H}
      GROUP BY 1 ORDER BY 1""", w=16, h=10, fmt="time_series", field_cfg=series("short", fill=0,
      overrides=[{"matcher": {"id": "byName", "options": "Unfulfilled"}, "properties": [
          {"id": "custom.drawStyle", "value": "bars"}, {"id": "custom.fillOpacity", "value": 60},
          {"id": "color", "value": {"mode": "fixed", "fixedColor": "#e34948"}}]}]), options=TS,
      desc="Red markers on the time axis = the first month each refresh added.")
a.add("barchart", "Actual / forecast ratio by hospital", f"""SELECT hospital_name AS "Hospital",
      round(sum(consumed_packs)::numeric / nullif(sum(forecast_packs), 0), 3) AS "Actual / forecast" {H}
      GROUP BY 1 ORDER BY 2 DESC""", w=8, h=10,
      field_cfg={"defaults": {"decimals": 3, "min": 0.9, "color": {"mode": "fixed", "fixedColor": "#2a78d6"}}, "overrides": []},
      options=BAR_H, desc="Axis starts at 0.9: all hospitals sit close to 1.00, the differences are what matter.")
a.row("Unfulfilled demand analysis")
a.add("timeseries", "Unfulfilled packs per month by disease category", f"""SELECT month_start::timestamptz AS time,
      disease_category AS metric, sum(unfulfilled_packs) AS value {H} GROUP BY 1, 2 ORDER BY 1""", w=16, h=10,
      fmt="time_series", field_cfg=series("short", draw="bars", fill=80, stack=True), options=TS)
a.add("barchart", "Unfulfilled packs by hospital type", f"""SELECT hospital_type AS "Hospital type",
      sum(unfulfilled_packs) AS "Unfulfilled", sum(emergency_request_packs) AS "Emergency requests" {H} GROUP BY 1 ORDER BY 2 DESC""",
      w=8, h=10, field_cfg=bars("short"), options=BAR_H)
a.add("timeseries", "Forecast bias % and error % per month", f"""SELECT month_start::timestamptz AS time,
      round(100 * sum(consumed_packs - forecast_packs)::numeric / nullif(sum(forecast_packs), 0), 2) AS "Bias % (consumed - forecast)",
      round(100 * sum(abs(consumed_packs - forecast_packs))::numeric / nullif(sum(forecast_packs), 0), 2) AS "Abs. error % (WAPE)" {H}
      GROUP BY 1 ORDER BY 1""", w=12, h=9, fmt="time_series", field_cfg=series("percent", fill=0, decimals=1), options=TS,
      desc="Negative bias = hospitals forecast more than they consume (safety stock).")
a.add("table", "Largest unfulfilled hospital x medicine gaps", f"""SELECT hospital_name AS "Hospital", generic_name AS "Medicine",
      disease_category AS "Category", sum(unfulfilled_packs) AS "Unfulfilled", sum(stockout_days) AS "Stockout days",
      round(100 * sum(received_packs)::numeric / nullif(sum(requested_packs), 0), 1) AS "Fill %" {H}
      GROUP BY 1, 2, 3 ORDER BY 4 DESC LIMIT 15""", w=12, h=9, options=TABLE,
      field_cfg={"defaults": {}, "overrides": [{"matcher": {"id": "byName", "options": "Unfulfilled"}, "properties": [
          {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "gradient"}},
          {"id": "color", "value": {"mode": "continuous-YlRd"}}]}]})

# ====================================================================== B channel revenue & margin
b = Board("sdi-bi-channel", "SDI BI · B · Channel Revenue Split & Gross Margin",
          "Retail vs Hospital vs E-commerce: who brings the revenue and who brings the margin?", SALES_VARS)
freshness_row(b)
b.row("Channel KPIs (filters: time range, channel, region, disease category)")
S = f"FROM bi.sales_monthly WHERE {SALES_F}"
b.add("stat", "Net revenue", f"""SELECT sum(net_sales_usd) AS "Net revenue" {S}""", w=4, h=5, field_cfg=stat("currencyUSD", 2), options=STAT_OPTS)
b.add("stat", "Gross margin", f"""SELECT sum(gross_margin_usd) AS "Gross margin" {S}""", w=4, h=5, field_cfg=stat("currencyUSD", 2, color="#1baf7a"), options=STAT_OPTS)
b.add("stat", "Gross margin %", f"""SELECT round(100 * sum(gross_margin_usd)::numeric / nullif(sum(net_sales_usd)::numeric, 0), 2) AS "GM %" {S}""",
      w=4, h=5, field_cfg=stat("percent", 2, color="#1baf7a"), options=STAT_OPTS)
b.add("stat", "Units sold (packs)", f"""SELECT sum(quantity_packs) AS "Units" {S}""", w=4, h=5, field_cfg=stat("short"), options=STAT_OPTS)
b.add("stat", "Transactions", f"""SELECT sum(txn_count) AS "Transactions" {S}""", w=4, h=5, field_cfg=stat("short"), options=STAT_OPTS)
b.add("stat", "Discount % of gross", f"""SELECT round(100 * sum(discount_usd)::numeric / nullif(sum(gross_sales_usd)::numeric, 0), 2) AS "Discount %" {S}""",
      w=4, h=5, field_cfg=stat("percent", 2, color="#eda100"), options=STAT_OPTS)
b.add("piechart", "Revenue split by channel", f"""SELECT sum(net_sales_usd) FILTER (WHERE channel_group='Retail') AS "Retail",
      sum(net_sales_usd) FILTER (WHERE channel_group='Hospital') AS "Hospital",
      sum(net_sales_usd) FILTER (WHERE channel_group='E-commerce') AS "E-commerce" {S}""", w=8, h=10,
      options={"pieType": "donut", "reduceOptions": {"values": False, "calcs": ["lastNotNull"]}, "displayLabels": ["percent"],
               "legend": {"showLegend": True, "displayMode": "table", "placement": "bottom", "values": ["value", "percent"]}},
      field_cfg={"defaults": {"unit": "currencyUSD", "decimals": 2, "color": {"mode": "palette-classic"}}, "overrides": channel_overrides()})
b.add("timeseries", "Monthly net revenue by channel", f"""SELECT month_start::timestamptz AS time, channel_group AS metric,
      sum(net_sales_usd) AS value {S} GROUP BY 1, 2 ORDER BY 1""", w=16, h=10, fmt="time_series",
      field_cfg=series("currencyUSD", fill=35, stack=True, overrides=channel_overrides()), options=TS)
b.row("Gross margin comparison")
b.add("barchart", "Net revenue vs gross margin by channel", f"""SELECT channel_group AS "Channel", sum(net_sales_usd) AS "Net revenue",
      sum(gross_margin_usd) AS "Gross margin", sum(cogs_usd) AS "COGS" {S} GROUP BY 1 ORDER BY 2 DESC""", w=8, h=10,
      field_cfg=bars("currencyUSD"), options={**BAR_V, "xTickLabelRotation": 0})
b.add("timeseries", "Gross margin % per month by channel", f"""SELECT month_start::timestamptz AS time, channel_group AS metric,
      round(100 * sum(gross_margin_usd)::numeric / nullif(sum(net_sales_usd)::numeric, 0), 2) AS value {S} GROUP BY 1, 2 ORDER BY 1""",
      w=16, h=10, fmt="time_series", field_cfg=series("percent", fill=0, decimals=1, overrides=channel_overrides()), options=TS)
b.add("table", "Gross margin % matrix: disease category x channel", f"""SELECT disease_category AS "Disease category",
      round(100 * sum(gross_margin_usd) FILTER (WHERE channel_group='Retail')::numeric / nullif(sum(net_sales_usd) FILTER (WHERE channel_group='Retail'), 0)::numeric, 2) AS "Retail GM %",
      round(100 * sum(gross_margin_usd) FILTER (WHERE channel_group='Hospital')::numeric / nullif(sum(net_sales_usd) FILTER (WHERE channel_group='Hospital'), 0)::numeric, 2) AS "Hospital GM %",
      round(100 * sum(gross_margin_usd) FILTER (WHERE channel_group='E-commerce')::numeric / nullif(sum(net_sales_usd) FILTER (WHERE channel_group='E-commerce'), 0)::numeric, 2) AS "E-commerce GM %",
      round(sum(net_sales_usd)::numeric, 0) AS "Net revenue" {S} GROUP BY 1 ORDER BY 5 DESC""", w=14, h=9, options=TABLE,
      field_cfg={"defaults": {"custom": {"cellOptions": {"type": "auto"}}}, "overrides": [
          {"matcher": {"id": "byRegexp", "options": ".*GM %"}, "properties": [
              {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "gradient"}},
              {"id": "color", "value": {"mode": "continuous-RdYlGr"}}, {"id": "unit", "value": "percent"},
              {"id": "min", "value": 0}, {"id": "max", "value": 40}]},
          {"matcher": {"id": "byName", "options": "Net revenue"}, "properties": [{"id": "unit", "value": "currencyUSD"}]}]})
b.add("barchart", "Net revenue by region and channel", f"""SELECT census_region AS "Region",
      sum(net_sales_usd) FILTER (WHERE channel_group='Retail') AS "Retail",
      sum(net_sales_usd) FILTER (WHERE channel_group='Hospital') AS "Hospital",
      sum(net_sales_usd) FILTER (WHERE channel_group='E-commerce') AS "E-commerce" {S} GROUP BY 1 ORDER BY 1""", w=10, h=9,
      field_cfg=bars("currencyUSD", overrides=channel_overrides()), options={**BAR_H, "stacking": "normal", "showValue": "never"})

# ====================================================================== C fast vs slow movers
MOVER_VARS = [var("tclass", "Therapeutic class", "SELECT DISTINCT therapeutic_class FROM bi.sales_monthly"),
              var("category", "Disease category", "SELECT DISTINCT disease_category FROM bi.sales_monthly"),
              custom_var("cold", "Cold chain (Y/N)", ["Y", "N"]),
              var("channel", "Channel", "SELECT DISTINCT channel_group FROM bi.sales_monthly")]
c = Board("sdi-bi-movers", "SDI BI · C · Fast vs Slow-Moving Cold-Chain Medicines",
          "Which SKUs move fastest / slowest in the newest 3 months of the selected range, by therapeutic class?", MOVER_VARS)
freshness_row(c)
# velocity window = the last 3 months of data inside the dashboard time range
WIN = f"""w AS (SELECT max(month_start) AS mx FROM bi.sales_monthly WHERE {T}),
          u AS (SELECT medicine_id, max(generic_name) AS generic_name, max(therapeutic_class) AS therapeutic_class,
                       max(cold_chain_flag) AS cold_chain_flag, sum(quantity_packs) AS units, sum(net_sales_usd) AS net
                FROM bi.sales_monthly, w WHERE month_start > w.mx - interval '3 months' AND month_start <= w.mx
                  AND {MOVER_F} GROUP BY 1)"""
c.row("Velocity window = newest 3 months inside the time picker (filters: therapeutic class, category, cold chain, channel)")
c.add("stat", "Velocity window", f"""WITH {WIN} SELECT to_char(mx - interval '2 months', 'Mon YYYY') || ' - ' || to_char(mx, 'Mon YYYY') AS "Window" FROM w""",
      w=6, h=4, field_cfg=stat(color="#8ab4f8"), options=TEXT_STAT)
c.add("stat", "SKUs analysed", f"""WITH {WIN} SELECT count(*) AS "SKUs" FROM u""", w=6, h=4, field_cfg=stat("short"), options=STAT_OPTS)
c.add("stat", "Top-10 share of units", f"""WITH {WIN}, r AS (SELECT units, row_number() OVER (ORDER BY units DESC) rn FROM u)
      SELECT round(100 * sum(units) FILTER (WHERE rn <= 10)::numeric / nullif(sum(units), 0), 1) AS "Top-10 share %" FROM r""",
      w=6, h=4, field_cfg=stat("percent", 1, color="#1baf7a"), options=STAT_OPTS, desc="Concentration: share of all units sold by the 10 fastest SKUs.")
c.add("stat", "Cold-chain SKUs in top 10", f"""WITH {WIN}, r AS (SELECT cold_chain_flag, row_number() OVER (ORDER BY units DESC) rn FROM u)
      SELECT count(*) FILTER (WHERE rn <= 10 AND cold_chain_flag = 'Y') AS "Cold-chain SKUs" FROM r""",
      w=6, h=4, field_cfg=stat("short", color="#2a78d6"), options=STAT_OPTS)
c.add("barchart", "Top 10 fast-moving medicines (units, newest 3 months)", f"""WITH {WIN}
      SELECT generic_name || ' (' || therapeutic_class || ')' AS "Medicine", units AS "Units" FROM u ORDER BY units DESC LIMIT 10""",
      w=12, h=11, field_cfg=bars("short", color="#1baf7a"), options={**BAR_H, "xTickLabelMaxLength": 40, "legend": {"showLegend": False}})
c.add("barchart", "Bottom 10 slow-moving medicines (units, newest 3 months)", f"""WITH {WIN}
      SELECT generic_name || ' (' || therapeutic_class || ')' AS "Medicine", units AS "Units" FROM u ORDER BY units ASC LIMIT 10""",
      w=12, h=11, field_cfg=bars("short", color="#e34948"), options={**BAR_H, "xTickLabelMaxLength": 40, "legend": {"showLegend": False}})
c.row("By therapeutic class")
c.add("table", "Velocity rank within each therapeutic class", f"""WITH {WIN}, r AS (
      SELECT therapeutic_class, generic_name, cold_chain_flag, units, net,
             rank() OVER (PARTITION BY therapeutic_class ORDER BY units DESC) AS rk,
             percent_rank() OVER (ORDER BY units DESC) AS pr FROM u)
      SELECT therapeutic_class AS "Therapeutic class", rk AS "Rank in class", generic_name AS "Medicine",
             cold_chain_flag AS "Cold chain", units AS "Units", round(net::numeric, 0) AS "Net revenue",
             CASE WHEN pr <= 0.2 THEN 'Fast (top 20%)' WHEN pr >= 0.8 THEN 'Slow (bottom 20%)' ELSE 'Medium' END AS "Velocity"
      FROM r ORDER BY 1, 2""", w=14, h=12, options=TABLE,
      field_cfg={"defaults": {}, "overrides": [
          {"matcher": {"id": "byName", "options": "Velocity"}, "properties": [
              {"id": "custom.cellOptions", "value": {"type": "color-background"}},
              {"id": "mappings", "value": [{"type": "value", "options": {
                  "Fast (top 20%)": {"color": "#1baf7a", "index": 0}, "Medium": {"color": "#d9d7cf", "index": 1},
                  "Slow (bottom 20%)": {"color": "#e34948", "index": 2}}}]}]},
          {"matcher": {"id": "byName", "options": "Net revenue"}, "properties": [{"id": "unit", "value": "currencyUSD"}]}]})
c.add("barchart", "Units by therapeutic class and velocity tier (top 15 classes)", f"""WITH {WIN}, r AS (
      SELECT therapeutic_class, units, percent_rank() OVER (ORDER BY units DESC) AS pr FROM u)
      SELECT therapeutic_class AS "Therapeutic class", sum(units) FILTER (WHERE pr <= 0.2) AS "Fast",
             sum(units) FILTER (WHERE pr > 0.2 AND pr < 0.8) AS "Medium", sum(units) FILTER (WHERE pr >= 0.8) AS "Slow"
      FROM r GROUP BY 1 ORDER BY sum(units) DESC LIMIT 15""", w=10, h=12,
      field_cfg=bars("short", overrides=[{"matcher": {"id": "byName", "options": k}, "properties": [
          {"id": "color", "value": {"mode": "fixed", "fixedColor": v}}]} for k, v in
          {"Fast": "#1baf7a", "Medium": "#b8b6ad", "Slow": "#e34948"}.items()]),
      options={**BAR_H, "stacking": "normal", "xTickLabelMaxLength": 30})
c.add("timeseries", "Monthly units of the current top-5 fast movers", f"""WITH {WIN}, top AS (SELECT medicine_id FROM u ORDER BY units DESC LIMIT 5)
      SELECT month_start::timestamptz AS time, generic_name AS metric, sum(quantity_packs) AS value FROM bi.sales_monthly
      WHERE {T} AND medicine_id IN (SELECT medicine_id FROM top) AND channel_group IN (${{channel:sqlstring}})
      GROUP BY 1, 2 ORDER BY 1""", w=12, h=9, fmt="time_series", field_cfg=series("short", fill=0), options=TS)
c.add("timeseries", "Monthly units of the current bottom-5 slow movers", f"""WITH {WIN}, bot AS (SELECT medicine_id FROM u ORDER BY units ASC LIMIT 5)
      SELECT month_start::timestamptz AS time, generic_name AS metric, sum(quantity_packs) AS value FROM bi.sales_monthly
      WHERE {T} AND medicine_id IN (SELECT medicine_id FROM bot) AND channel_group IN (${{channel:sqlstring}})
      GROUP BY 1, 2 ORDER BY 1""", w=12, h=9, fmt="time_series", field_cfg=series("short", fill=0), options=TS)

BOARDS = (o, a, b, c)

if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for board in BOARDS:
        (OUT / f"{board.uid}.json").write_text(json.dumps(board.json(), indent=2))
        print("wrote", board.uid, sum(p["type"] != "row" for p in board.panels), "panels")
