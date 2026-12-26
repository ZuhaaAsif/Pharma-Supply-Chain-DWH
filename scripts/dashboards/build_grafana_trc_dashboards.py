"""
Generates the Phase-3 BUSINESS-INTELLIGENCE dashboards (End-to-End Traceability & Cold-Chain Performance) as
Grafana JSON (grafana/trc_dashboards/, provisioned into the "TRC Business Intelligence" folder).

  * LIVE panels read the speed layer (trc_live.*) that trc_telemetry_microbatch updates every 2 minutes, labelled
    through bi_trc.device_directory. "Live" = the newest processed reading (the replayed stream clock), so the
    heatmaps keep working when synthetic future quarters are replayed.
  * Everything else reads the bi_trc serving layer that trc_bi_refresh republishes after each mart refresh.

    python scripts/dashboards/build_grafana_trc_dashboards.py

  0  Cold-Chain Overview & Refresh History
  A  Live Temperature & Humidity Excursion Heatmaps  (warehouse zones & in-transit vehicles)
  B  Carrier OTIF Delivery Performance & Freight Cost Efficiency
  C  End-to-End Traceability & Compliance            (batch -> shipment -> vehicle -> warehouse, excursion log)
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_grafana_bi_dashboards import (BAR_H, BAR_V, STAT_OPTS, TABLE, TEXT_STAT, TS, Board, bars, q, series,  # noqa: E402
                                         stat, var)

OUT = Path(__file__).resolve().parents[2] / "grafana" / "trc_dashboards"
GOOD, AMBER, ORANGE, RED, VIOLET, LIGHT = "#0ca30c", "#fab219", "#eb6834", "#d03b3b", "#6250d6", "#8ab4f8"
SEV_COLORS = {"Critical": RED, "Major": ORANGE, "Minor": AMBER}
STATUS_COLORS = {"Intact": GOOD, "Excursion - QA review": ORANGE, "Excursion - reject candidate": RED,
                 "No telemetry": "#9a9890"}
CARRIER_COLORS = {}  # palette-classic


class TrcBoard(Board):
    def __init__(self, *a, **k):
        super().__init__(*a, time_from="2023-01-01T00:00:00.000Z", time_to="2027-06-30T23:59:59.000Z", **k)

    def json(self):
        j = super().json()
        j["tags"] = ["trc", "phase-3", "business-intelligence-traceability"]
        j["links"] = [{"title": "TRC BI dashboards", "type": "dashboards", "tags": ["business-intelligence-traceability"],
                       "asDropdown": True, "includeVars": False, "keepTime": True},
                      {"title": "IER BI dashboards (Phase 2)", "type": "dashboards",
                       "tags": ["business-intelligence-inventory"], "asDropdown": True},
                      {"title": "SDI BI dashboards (Phase 1)", "type": "dashboards", "tags": ["business-intelligence"],
                       "asDropdown": True},
                      {"title": "DE dashboards", "type": "dashboards", "tags": ["data-engineering"], "asDropdown": True}]
        j["annotations"]["list"][0]["target"]["rawSql"] = q(
            """SELECT data_from::timestamptz AS time, 'Phase-3 refresh ' || refresh_no || ' loaded: ' || latest_label AS text,
               'refresh' AS tags FROM bi_trc.refresh_log WHERE refresh_no > 0 AND data_from IS NOT NULL""")
        j["refresh"] = "1m"
        return j


def color_by(mapping: dict) -> list[dict]:
    return [{"matcher": {"id": "byName", "options": k}, "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": v}}]}
            for k, v in mapping.items()]


def value_cells(col: str, mapping: dict) -> dict:
    return {"matcher": {"id": "byName", "options": col}, "properties": [
        {"id": "custom.cellOptions", "value": {"type": "color-background"}},
        {"id": "color", "value": {"mode": "fixed", "fixedColor": "transparent"}},
        {"id": "mappings", "value": [{"type": "value", "options": {
            k: {"color": v, "index": i} for i, (k, v) in enumerate(mapping.items())}}]}]}


def thr_cells(col_regex: str, steps: list[tuple[float, str]], unit: str | None = None, decimals: int | None = None) -> dict:
    props = [{"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}},
             {"id": "color", "value": {"mode": "thresholds"}},
             {"id": "thresholds", "value": {"mode": "absolute", "steps": [{"color": "transparent", "value": None}] +
                                            [{"color": c, "value": v} for v, c in steps]}}]
    if unit:
        props.append({"id": "unit", "value": unit})
    if decimals is not None:
        props.append({"id": "decimals", "value": decimals})
    return {"matcher": {"id": "byRegexp", "options": col_regex}, "properties": props}


# tolerance-band index: 0 = centre of the medicine's band, 100 = on the limit, > 100 = excursion
BAND_STEPS = [(0, "#cfe9cf"), (50, "#7cc47c"), (80, AMBER), (100.0001, ORANGE), (125, RED)]
HEAT_CFG = {"defaults": {"unit": "none", "decimals": 0, "noValue": "",
                         "custom": {"align": "center", "cellOptions": {"type": "color-background", "mode": "basic"},
                                    "width": 46},
                         "color": {"mode": "thresholds"},
                         "thresholds": {"mode": "absolute", "steps": [{"color": "transparent", "value": None}] +
                                        [{"color": c, "value": v} for v, c in BAND_STEPS]}},
            "overrides": [{"matcher": {"id": "byRegexp", "options": "^(Zone|Vehicle).*"},
                           "properties": [{"id": "custom.width", "value": 230},
                                          {"id": "custom.cellOptions", "value": {"type": "auto"}},
                                          {"id": "custom.align", "value": "left"}]}]}


def matrix(row: str, col: str, val: str) -> list[dict]:
    return [{"id": "groupingToMatrix", "options": {"rowField": row, "columnField": col, "valueField": val,
                                                   "emptyValue": "null"}}]


TEMP_IDX = """greatest(abs(h.temp_max_c - (h.limit_min_c + h.limit_max_c) / 2), abs(h.temp_min_c - (h.limit_min_c + h.limit_max_c) / 2))
              / nullif((h.limit_max_c - h.limit_min_c) / 2, 0) * 100"""
HUM_IDX = "h.hum_max_pct / nullif(d.max_humidity_pct, 0) * 100"
ZONE_ANCHOR = "(SELECT max(hour_start) FROM trc_live.hourly_exposure WHERE asset_type = 'WarehouseZone')"
VEH_ANCHOR = "(SELECT max(hour_start) FROM trc_live.hourly_exposure WHERE asset_type = 'Shipment')"
ZF = "coalesce(d.warehouse_name, d.warehouse_id, 'Unknown') IN (${warehouse:sqlstring}) AND coalesce(d.zone_type, 'Unknown') IN (${ztype:sqlstring})"
CF = "carrier_name IN (${carrier:sqlstring}) AND transport_mode IN (${mode:sqlstring})"


def freshness_row(b: Board):
    b.add("stat", "Refresh", """SELECT CASE WHEN refresh_no = 0 THEN 'Base load' ELSE 'Refresh ' || refresh_no END AS "Showing"
          FROM bi_trc.refresh_log ORDER BY refresh_no DESC LIMIT 1""", w=4, h=4, field_cfg=stat(color=VIOLET),
          options=TEXT_STAT, desc="Phase 3: base load (history through Dec 2026), refresh 1 = 2027Q1, refresh 2 = 2027Q2.")
    b.add("stat", "Mart data through", """SELECT to_char(data_through, 'DD Mon YYYY') AS "Last reading day" FROM bi_trc.refresh_log
          ORDER BY refresh_no DESC LIMIT 1""", w=4, h=4, field_cfg=stat(color=LIGHT), options=TEXT_STAT)
    b.add("stat", "Live stream at", """SELECT to_char(max(event_ts) AT TIME ZONE 'UTC', 'DD Mon YYYY HH24:MI') AS "Newest reading"
          FROM trc_live.reading_check""", w=4, h=4, field_cfg=stat(color=GOOD), options=TEXT_STAT,
          desc="Newest reading the 2-minute micro-batch DAG has processed (speed layer).")
    b.add("stat", "Last micro-batch", """SELECT to_char(max(finished_at) AT TIME ZONE 'UTC', 'DD Mon HH24:MI:SS "UTC"') AS "Processed"
          FROM ops.trc_microbatch_log""", w=4, h=4, field_cfg=stat(color=GOOD), options=TEXT_STAT)
    b.add("stat", "Readings in DWH", """SELECT reading_rows AS "fact_sensor_reading rows" FROM bi_trc.refresh_log
          ORDER BY refresh_no DESC LIMIT 1""", w=4, h=4, field_cfg=stat("short"), options=STAT_OPTS)
    b.add("stat", "Open excursion alerts", """SELECT count(*) AS "Open" FROM trc_live.excursion_event WHERE status = 'Open'""",
          w=4, h=4, field_cfg=stat("short", thresholds=[(None, GOOD), (1, RED)]), options=STAT_OPTS,
          desc="Episodes whose logger has not yet reported an in-range reading again.")


KPI = """SELECT CASE WHEN refresh_no = 0 THEN 'Base (Q4 2026)' WHEN refresh_no = 1 THEN 'Refresh 1 (Q1 2027)'
                ELSE 'Refresh 2 (Q2 2027)' END AS "Load", {cols}
         FROM bi_trc.kpi_history WHERE segment = 'All' GROUP BY refresh_no ORDER BY refresh_no"""


def kcol(kpi: str, label: str, digits: int = 0) -> str:
    return f"""round(max(value) FILTER (WHERE kpi = '{kpi}')::numeric, {digits}) AS "{label}\""""


# ====================================================================== 0 overview
o = TrcBoard("trc-bi-overview", "TRC BI · 0 · Cold-Chain Overview & Refresh History",
             "Phase 3 - End-to-End Traceability & Cold-Chain Performance: what changed after each refresh")
freshness_row(o)
o.row("Headline KPIs of the newest quarter after each refresh (bi_trc.kpi_history - frozen at every publish)")
o.add("barchart", "Carrier delivery performance (%)", KPI.format(cols=", ".join([
      kcol("otif_pct", "OTIF %", 1), kcol("on_time_pct", "On time %", 1), kcol("in_full_pct", "In full %", 1)])),
      w=8, h=9, field_cfg=bars("percent", 1), options={**BAR_V, "xTickLabelRotation": 0},
      desc="Share of shipment lines delivered on time AND in full, over the newest 3 months of dispatches.")
o.add("barchart", "Freight cost efficiency (USD)", KPI.format(cols=", ".join([
      kcol("freight_per_pack_usd", "USD per pack", 3), kcol("freight_per_1k_pack_miles_usd", "USD per 1,000 pack-miles", 3)])),
      w=8, h=9, field_cfg=bars("currencyUSD", 3), options={**BAR_V, "xTickLabelRotation": 0})
o.add("barchart", "Excursion episodes in the newest quarter", KPI.format(cols=", ".join([
      kcol("zone_excursions", "Warehouse zones"), kcol("transit_excursions", "In transit"),
      kcol("critical_excursions", "of which Critical")])),
      w=8, h=9, field_cfg=bars("short", overrides=color_by({"Warehouse zones": LIGHT, "In transit": ORANGE,
                                                             "of which Critical": RED})),
      options={**BAR_V, "xTickLabelRotation": 0},
      desc="Base data has no in-transit excursions; the Phase-3 refreshes inject reefer failures (see report).")
o.row("Refresh log and how the answers moved")
o.add("table", "Refresh log (bi_trc.refresh_log)", """SELECT refresh_no AS "#", latest_label AS "Newest batch",
      data_from AS "New data from", data_through AS "Data through", reading_rows AS "Readings", hourly_rows AS "Logger-hours",
      excursion_rows AS "Excursions", shipment_lines AS "Shipment lines", round(publish_seconds::numeric, 2) AS "Publish s",
      published_at AS "Published at" FROM bi_trc.refresh_log ORDER BY 1""", w=24, h=6, options=TABLE)
o.add("table", "KPI change refresh-over-refresh (newest quarter)", """WITH k AS (SELECT kpi, refresh_no, value FROM bi_trc.kpi_history
      WHERE segment = 'All') SELECT CASE kpi WHEN 'otif_pct' THEN 'OTIF %' WHEN 'on_time_pct' THEN 'On time %'
      WHEN 'in_full_pct' THEN 'In full %' WHEN 'freight_per_pack_usd' THEN 'Freight USD / pack'
      WHEN 'freight_per_1k_pack_miles_usd' THEN 'Freight USD / 1,000 pack-miles' WHEN 'cold_chain_intact_pct' THEN 'Monitored shipments intact %'
      WHEN 'excursions' THEN 'Excursion episodes' WHEN 'critical_excursions' THEN 'Critical excursions'
      WHEN 'value_exposed_usd' THEN 'Goods value exposed (USD)' WHEN 'zone_time_in_range_pct' THEN 'Zone time in range %'
      WHEN 'cold_zone_mkt_c' THEN 'Cold-zone mean kinetic temperature (C)'
      WHEN 'ambient_zone_mkt_c' THEN 'Ambient-zone mean kinetic temperature (C)' WHEN 'median_detection_latency_s' THEN 'Median alert latency (s)'
      ELSE kpi END AS "KPI",
      round(max(value) FILTER (WHERE refresh_no = 0)::numeric, 2) AS "Base",
      round(max(value) FILTER (WHERE refresh_no = 1)::numeric, 2) AS "Refresh 1",
      round(max(value) FILTER (WHERE refresh_no = 2)::numeric, 2) AS "Refresh 2",
      round((max(value) FILTER (WHERE refresh_no = 2) - max(value) FILTER (WHERE refresh_no = 0))::numeric, 2) AS "Change base -> R2"
      FROM k WHERE kpi IN ('otif_pct','on_time_pct','in_full_pct','freight_per_pack_usd','freight_per_1k_pack_miles_usd',
      'cold_chain_intact_pct','excursions','critical_excursions','value_exposed_usd','zone_time_in_range_pct','cold_zone_mkt_c','ambient_zone_mkt_c',
      'median_detection_latency_s') GROUP BY kpi ORDER BY 1""", w=14, h=11, options=TABLE)
o.add("piechart", "Cold-chain verdict of monitored shipments (all history)", """SELECT cold_chain_status AS "Status",
      count(*) AS "Shipments" FROM bi_trc.vehicle_trips GROUP BY 1 ORDER BY 2 DESC""", w=10, h=11,
      options={"pieType": "donut", "reduceOptions": {"values": True, "calcs": ["lastNotNull"], "fields": ""},
               "legend": {"showLegend": True, "displayMode": "table", "placement": "right", "values": ["value", "percent"]},
               "displayLabels": []},
      field_cfg={"defaults": {"unit": "short", "color": {"mode": "palette-classic"}}, "overrides": color_by(STATUS_COLORS)})

# ====================================================================== A live heatmaps
A_VARS = [var("warehouse", "Warehouse", "SELECT DISTINCT coalesce(warehouse_name, warehouse_id, 'Unknown') FROM bi_trc.device_directory "
              "WHERE asset_type = 'WarehouseZone'"),
          var("ztype", "Zone type", "SELECT DISTINCT coalesce(zone_type, 'Unknown') FROM bi_trc.device_directory WHERE asset_type = 'WarehouseZone'")]
a = TrcBoard("trc-bi-heatmaps", "TRC BI · A · Live Temperature & Humidity Excursion Heatmaps",
             "Warehouse zones and in-transit vehicles - % of each medicine's tolerance band used, updated every 2 minutes", A_VARS)
a.add("stat", "Zones in excursion (last 24 h)", f"""SELECT count(DISTINCT h.device_id) AS "Zones" FROM trc_live.hourly_exposure h
      LEFT JOIN bi_trc.device_directory d USING (device_id) WHERE h.asset_type = 'WarehouseZone'
      AND h.hour_start > {ZONE_ANCHOR} - interval '24 hours' AND h.temp_breach_readings + h.hum_breach_readings > 0 AND {ZF}""",
      w=5, h=4, field_cfg=stat("short", thresholds=[(None, GOOD), (1, RED)]), options=STAT_OPTS)
a.add("stat", "Vehicles in excursion (last 24 h)", f"""SELECT count(DISTINCT device_id) AS "Vehicles" FROM trc_live.hourly_exposure
      WHERE asset_type = 'Shipment' AND hour_start > {VEH_ANCHOR} - interval '24 hours'
      AND temp_breach_readings + hum_breach_readings > 0""", w=5, h=4,
      field_cfg=stat("short", thresholds=[(None, GOOD), (1, RED)]), options=STAT_OPTS)
a.add("stat", "Vehicles on the road (last 24 h)", f"""SELECT count(DISTINCT device_id) AS "Vehicles" FROM trc_live.hourly_exposure
      WHERE asset_type = 'Shipment' AND hour_start > {VEH_ANCHOR} - interval '24 hours'""", w=5, h=4,
      field_cfg=stat("short", color=LIGHT), options=STAT_OPTS)
a.add("stat", "Excursion minutes (last 7 days)", f"""SELECT round(sum(excursion_minutes)) AS "Minutes" FROM trc_live.hourly_exposure
      WHERE hour_start > {ZONE_ANCHOR} - interval '7 days'""", w=5, h=4, field_cfg=stat("short", color=ORANGE), options=STAT_OPTS,
      desc="Each breach reading counts for the interval since the logger's previous reading (conservative).")
a.add("stat", "Heatmap legend", """SELECT '0-80 in band · 80-100 near limit · >100 EXCURSION' AS "Cell value = % of tolerance band used\"""",
      w=4, h=4, field_cfg=stat(color="#9a9890"), options={**TEXT_STAT, "text": {"valueSize": 13}},
      desc="0 = centre of the medicine's band (e.g. 5 C for 2-8 C), 100 = on the limit, 125 = a quarter of the band beyond it.")
a.row("Warehouse zones - temperature, 6-hour buckets, last 7 days of the live stream")
a.add("table", "Zone temperature heatmap (% of tolerance band used, max per 6 h)", f"""
      SELECT coalesce(d.device_label, h.device_id) || '  [' || coalesce(d.limit_min_c::int::text, '?') || '-' ||
             coalesce(d.limit_max_c::int::text, '?') || ' C]' AS "Zone",
             to_char(date_bin('6 hours', h.hour_start, TIMESTAMPTZ '2000-01-01'), 'Dy DD Mon HH24"h"') AS "bucket",
             round(max({TEMP_IDX})) AS "idx", min(date_bin('6 hours', h.hour_start, TIMESTAMPTZ '2000-01-01')) AS b
      FROM trc_live.hourly_exposure h LEFT JOIN bi_trc.device_directory d USING (device_id)
      WHERE h.asset_type = 'WarehouseZone' AND h.hour_start > {ZONE_ANCHOR} - interval '7 days' AND {ZF}
      GROUP BY 1, 2 ORDER BY b, 1""", w=24, h=14, options={**TABLE, "cellHeight": "sm"}, field_cfg=HEAT_CFG,
      transformations=[{"id": "organize", "options": {"excludeByName": {"b": True}}}] + matrix("Zone", "bucket", "idx"),
      desc="Rows = zone loggers (validation range in brackets = strictest medicine stocked there). Red cells are excursions.")
a.add("table", "Zone humidity heatmap (% of the max-humidity limit, max per 6 h)", f"""
      SELECT coalesce(d.device_label, h.device_id) || '  [<= ' || coalesce(d.max_humidity_pct::int::text, '?') || ' %RH]' AS "Zone",
             to_char(date_bin('6 hours', h.hour_start, TIMESTAMPTZ '2000-01-01'), 'Dy DD Mon HH24"h"') AS "bucket",
             round(max({HUM_IDX})) AS "idx", min(date_bin('6 hours', h.hour_start, TIMESTAMPTZ '2000-01-01')) AS b
      FROM trc_live.hourly_exposure h LEFT JOIN bi_trc.device_directory d USING (device_id)
      WHERE h.asset_type = 'WarehouseZone' AND h.hour_start > {ZONE_ANCHOR} - interval '7 days' AND {ZF}
      GROUP BY 1, 2 ORDER BY b, 1""", w=24, h=14, options={**TABLE, "cellHeight": "sm"}, field_cfg=HEAT_CFG,
      transformations=[{"id": "organize", "options": {"excludeByName": {"b": True}}}] + matrix("Zone", "bucket", "idx"))
a.row("In-transit vehicles - temperature by hour on the road (vehicles reporting in the last 7 days of the live stream)")
a.add("table", "Vehicle temperature heatmap (% of tolerance band used, per trip hour)", f"""
      WITH trips AS (SELECT device_id, min(hour_start) t0, max(hour_start) t1,
                            max(temp_breach_readings + hum_breach_readings) worst
                     FROM trc_live.hourly_exposure WHERE asset_type = 'Shipment'
                     AND hour_start > {VEH_ANCHOR} - interval '7 days' GROUP BY 1),
           pick AS (SELECT * FROM trips ORDER BY worst DESC, t0 DESC LIMIT 30)
      SELECT coalesce(d.device_label, h.device_id) || ' · ' || coalesce(d.shipment_id, '') || '  [' ||
             coalesce(d.limit_min_c::int::text, '?') || '-' || coalesce(d.limit_max_c::int::text, '?') || ' C]' AS "Vehicle",
             '+' || lpad(floor(extract(epoch FROM h.hour_start - p.t0) / 3600)::int::text, 3, '0') || 'h' AS "trip_hour",
             round(max({TEMP_IDX})) AS "idx"
      FROM trc_live.hourly_exposure h JOIN pick p USING (device_id) LEFT JOIN bi_trc.device_directory d USING (device_id)
      WHERE h.hour_start >= p.t0 GROUP BY 1, 2 ORDER BY 2, 1""", w=24, h=16, options={**TABLE, "cellHeight": "sm"}, field_cfg=HEAT_CFG,
      transformations=matrix("Vehicle", "trip_hour", "idx"),
      desc="One row per transport logger (= vehicle) with the strictest range of the medicines on its shipment. Worst trips first.")
a.row("Excursion episodes and trend")
a.add("table", "Latest excursion episodes (speed layer, open ones first)", """
      SELECT e.status AS "Status", e.severity AS "Severity", e.excursion_type AS "Type",
             coalesce(d.device_label, e.device_id) AS "Where", e.shipment_id AS "Shipment", e.start_ts AS "Start",
             round(e.duration_min::numeric) AS "Minutes", e.readings AS "Readings", round(e.peak_value::numeric, 1) AS "Peak",
             round(e.limit_value::numeric, 1) AS "Limit", round(e.detection_latency_s::numeric, 1) AS "Alert latency s"
      FROM trc_live.excursion_event e LEFT JOIN bi_trc.device_directory d USING (device_id)
      ORDER BY (e.status = 'Open') DESC, e.start_ts DESC LIMIT 40""", w=14, h=12,
      field_cfg={"defaults": {}, "overrides": [value_cells("Severity", SEV_COLORS),
                                               value_cells("Status", {"Open": RED, "Closed": "#5b5b5b"})]},
      options=TABLE)
a.add("timeseries", "Daily max deviation outside the band per zone (batch layer, dashboard time range)", f"""
      SELECT day::timestamptz AS time, storage_zone_id AS metric, max_dev_c AS value FROM bi_trc.zone_daily
      WHERE $__timeFilter(day) AND max_dev_c > 0 AND coalesce(warehouse_name, warehouse_id) IN (${{warehouse:sqlstring}})
      ORDER BY 1""", w=10, h=12, fmt="time_series", field_cfg=series("celsius", draw="points", fill=0), options=TS,
      desc="Only days with an excursion are drawn. Use the time picker to compare refresh quarters.")

# ====================================================================== B carrier OTIF & freight
B_VARS = [var("carrier", "Carrier", "SELECT DISTINCT carrier_name FROM bi_trc.carrier_monthly"),
          var("mode", "Transport mode", "SELECT DISTINCT transport_mode FROM bi_trc.carrier_monthly")]
CM = f"FROM bi_trc.carrier_monthly WHERE $__timeFilter(month_start) AND {CF}"
SL = f"FROM bi_trc.shipment_lines WHERE $__timeFilter(dispatch_date) AND {CF}"
bb = TrcBoard("trc-bi-carriers", "TRC BI · B · Carrier OTIF Delivery Performance & Freight Cost Efficiency",
              "Manufacturer -> warehouse deliveries: on time, in full, and what each carrier costs per pack and per pack-mile",
              B_VARS)
freshness_row(bb)
bb.add("stat", "OTIF %", f"""SELECT round(100.0 * sum(otif_lines) / nullif(sum(lines), 0), 1) AS "OTIF %" {CM}""", w=4, h=5,
       field_cfg=stat("percent", 1, thresholds=[(None, RED), (60, ORANGE), (75, AMBER), (90, GOOD)]), options=STAT_OPTS)
bb.add("stat", "On time %", f"""SELECT round(100.0 * sum(on_time_lines) / nullif(sum(lines), 0), 1) AS "On time %" {CM}""",
       w=4, h=5, field_cfg=stat("percent", 1, color=LIGHT), options=STAT_OPTS)
bb.add("stat", "In full %", f"""SELECT round(100.0 * sum(in_full_lines) / nullif(sum(lines), 0), 1) AS "In full %" {CM}""",
       w=4, h=5, field_cfg=stat("percent", 1, color=LIGHT), options=STAT_OPTS)
bb.add("stat", "Freight per pack", f"""SELECT sum(freight_cost_usd) / nullif(sum(shipped_packs), 0) AS "USD / pack" {CM}""",
       w=4, h=5, field_cfg=stat("currencyUSD", 3, color=VIOLET), options=STAT_OPTS)
bb.add("stat", "Freight per 1,000 pack-miles", f"""SELECT 1000 * sum(freight_cost_usd) / nullif(sum(shipped_packs * distance_miles), 0)
       AS "USD / 1k pack-mi" {SL}""", w=4, h=5, field_cfg=stat("currencyUSD", 3, color=VIOLET), options=STAT_OPTS,
       desc="Distance-normalised cost: fair comparison between short road legs and long air legs.")
bb.add("stat", "Freight spend", f"""SELECT sum(freight_cost_usd) AS "USD" {CM}""", w=4, h=5,
       field_cfg=stat("currencyUSD", 0, color=VIOLET), options=STAT_OPTS)
bb.row("OTIF delivery performance")
bb.add("barchart", "OTIF / on time / in full by carrier (%)", f"""SELECT carrier_name AS "Carrier",
       round(100.0 * sum(otif_lines) / sum(lines), 1) AS "OTIF %", round(100.0 * sum(on_time_lines) / sum(lines), 1) AS "On time %",
       round(100.0 * sum(in_full_lines) / sum(lines), 1) AS "In full %" {CM} GROUP BY 1 ORDER BY 2 DESC""", w=12, h=9,
       field_cfg=bars("percent", 1, overrides=color_by({"OTIF %": "#2a78d6", "On time %": LIGHT, "In full %": "#1baf7a"})),
       options={**BAR_V, "xTickLabelRotation": -20})
bb.add("timeseries", "OTIF % by carrier (monthly)", f"""SELECT month_start::timestamptz AS time, carrier_name AS metric,
       round(100.0 * sum(otif_lines) / sum(lines), 1) AS value {CM} GROUP BY 1, 2 ORDER BY 1""", w=12, h=9, fmt="time_series",
       field_cfg=series("percent", fill=0), options=TS, desc="Monthly OTIF per carrier; sparse months are single lines.")
bb.add("barchart", "Why lines missed OTIF - exception reason by carrier (lines)", f"""SELECT exception_reason AS "Reason",
       carrier_name AS carrier, count(*) AS lines {SL} AND NOT otif GROUP BY 1, 2 ORDER BY 1, 2""", w=12, h=9,
       field_cfg=bars("short"), options={**BAR_H, "stacking": "normal"},
       transformations=[{"id": "groupingToMatrix", "options": {"rowField": "Reason", "columnField": "carrier",
                                                               "valueField": "lines", "emptyValue": "zero"}}])
bb.add("table", "Late / short lines (drill-through)", f"""SELECT dispatch_date AS "Dispatched", shipment_id AS "Shipment",
       carrier_name AS "Carrier", transport_mode AS "Mode", warehouse_id AS "To", generic_name AS "Medicine",
       delay_days AS "Days late", shipped_packs - received_packs AS "Packs short/damaged", exception_reason AS "Reason"
       {SL} AND NOT otif ORDER BY delay_days DESC NULLS LAST, dispatch_date DESC LIMIT 60""", w=12, h=9,
       field_cfg={"defaults": {}, "overrides": [thr_cells("Days late", [(1, AMBER), (3, ORANGE), (6, RED)])]}, options=TABLE)
bb.row("Freight cost efficiency")
bb.add("barchart", "Freight cost per pack by carrier x mode (USD)", f"""SELECT carrier_name || ' · ' || transport_mode AS "Carrier · mode",
       round((sum(freight_cost_usd) / sum(shipped_packs))::numeric, 4) AS "USD per pack" {CM} GROUP BY 1 ORDER BY 2 DESC""",
       w=12, h=9, field_cfg=bars("currencyUSD", 3, color=VIOLET), options=BAR_H)
bb.add("timeseries", "Freight cost per 1,000 pack-miles by transport mode (monthly)", f"""SELECT date_trunc('month', dispatch_date)::timestamptz AS time,
       transport_mode AS metric, 1000 * sum(freight_cost_usd) / nullif(sum(shipped_packs * distance_miles), 0) AS value
       {SL} GROUP BY 1, 2 ORDER BY 1""", w=12, h=9, fmt="time_series", field_cfg=series("currencyUSD", fill=0, decimals=3), options=TS)
bb.add("table", "Carrier scorecard (cost vs service vs cold chain)", f"""SELECT carrier_name AS "Carrier", transport_mode AS "Mode",
       sum(shipments) AS "Shipments", sum(lines) AS "Lines", round(100.0 * sum(otif_lines) / sum(lines), 1) AS "OTIF %",
       round(avg(avg_delay_days)::numeric, 2) AS "Avg delay d", round(avg(avg_transit_hours)::numeric, 1) AS "Avg transit h",
       round((sum(freight_cost_usd) / sum(shipped_packs))::numeric, 4) AS "USD / pack",
       round((sum(freight_cost_usd) / nullif(sum(freight_cost_usd / nullif(freight_per_mile_usd, 0)), 0))::numeric, 3) AS "USD / mile",
       sum(damaged_packs) AS "Damaged packs",
       round(100.0 * sum(excursion_shipments) / nullif(sum(monitored_shipments), 0), 2) AS "Excursion rate %"
       {CM} GROUP BY 1, 2 ORDER BY 5 DESC""", w=24, h=8,
       field_cfg={"defaults": {}, "overrides": [
           thr_cells("OTIF %", [(0, RED), (60, ORANGE), (75, AMBER), (90, GOOD)], "percent", 1),
           thr_cells("Excursion rate %", [(0.001, AMBER), (2, ORANGE), (5, RED)], "percent", 2)]}, options=TABLE)

# ====================================================================== C traceability & compliance
c = TrcBoard("trc-bi-traceability", "TRC BI · C · End-to-End Traceability & Compliance",
             "Batch -> plant -> carrier / vehicle -> warehouse, with the cold-chain verdict of every monitored shipment")
freshness_row(c)
TR = "FROM bi_trc.vehicle_trips WHERE $__timeFilter(dispatch_date)"
c.add("stat", "Monitored shipments", f"""SELECT count(*) FILTER (WHERE cold_chain_status <> 'No telemetry') AS "Shipments" {TR}""",
      w=5, h=5, field_cfg=stat("short", color=LIGHT), options=STAT_OPTS)
c.add("stat", "Cold chain intact %", f"""SELECT round(100.0 * count(*) FILTER (WHERE cold_chain_status = 'Intact')
      / nullif(count(*) FILTER (WHERE cold_chain_status <> 'No telemetry'), 0), 2) AS "Intact %" {TR}""", w=5, h=5,
      field_cfg=stat("percent", 2, thresholds=[(None, RED), (95, AMBER), (99, GOOD)]), options=STAT_OPTS)
c.add("stat", "Reject candidates", f"""SELECT count(*) FILTER (WHERE cold_chain_status = 'Excursion - reject candidate')
      AS "Shipments" {TR}""", w=5, h=5, field_cfg=stat("short", thresholds=[(None, GOOD), (1, RED)]), options=STAT_OPTS,
      desc="Any Critical excursion (> 2 C beyond the band or >= 6 h) -> QA must decide release / destruction.")
c.add("stat", "Goods value exposed (excursions)", """SELECT sum(value_exposed_usd) AS "USD" FROM bi_trc.excursions
      WHERE $__timeFilter(start_ts)""", w=5, h=5, field_cfg=stat("currencyUSD", 0, color=ORANGE), options=STAT_OPTS)
c.add("stat", "Telemetry coverage", f"""SELECT round(avg(telemetry_coverage_pct)::numeric, 1) AS "% of transit time" {TR}
      AND telemetry_readings > 0""", w=4, h=5, field_cfg=stat("percent", 1, color=LIGHT), options=STAT_OPTS)
c.add("table", "Shipments with an excursion - full trace", f"""SELECT dispatch_date AS "Dispatched", shipment_id AS "Shipment",
      plant_name AS "From plant", vehicle_id AS "Vehicle", carrier_name AS "Carrier", transport_mode AS "Mode",
      warehouse_id AS "To", medicines AS "Medicines", round(max_temp_c::numeric, 1) AS "Max C",
      round(excursion_minutes::numeric) AS "Excursion min", round(mkt_c::numeric, 2) AS "MKT C", max_severity AS "Worst",
      cold_chain_status AS "Verdict", round(goods_value_usd::numeric) AS "Goods USD"
      {TR} AND cold_chain_status LIKE 'Excursion%' ORDER BY dispatch_date DESC""", w=24, h=9,
      field_cfg={"defaults": {}, "overrides": [value_cells("Verdict", STATUS_COLORS), value_cells("Worst", SEV_COLORS)]},
      options=TABLE)
c.add("table", "Excursion log - all episodes (bi_trc.excursions)", """SELECT start_ts AS "Start", asset_type AS "Asset",
      excursion_type AS "Type", severity AS "Severity", location_label AS "Where", carrier_name AS "Carrier",
      medicine AS "Binding medicine", round(duration_min::numeric) AS "Minutes", round(peak_value::numeric, 1) AS "Peak",
      round(limit_value::numeric, 1) AS "Limit", packs_exposed AS "Packs exposed", round(value_exposed_usd::numeric) AS "USD exposed",
      batch_label AS "Batch" FROM bi_trc.excursions WHERE $__timeFilter(start_ts) ORDER BY start_ts DESC LIMIT 200""",
      w=16, h=10, field_cfg={"defaults": {}, "overrides": [value_cells("Severity", SEV_COLORS)]}, options=TABLE)
c.add("barchart", "Excursions by severity and asset type", """SELECT severity AS "Severity",
      count(*) FILTER (WHERE asset_type = 'WarehouseZone') AS "Warehouse zone", count(*) FILTER (WHERE asset_type = 'Shipment') AS "In transit"
      FROM bi_trc.excursions WHERE $__timeFilter(start_ts) GROUP BY 1
      ORDER BY CASE severity WHEN 'Critical' THEN 1 WHEN 'Major' THEN 2 ELSE 3 END""", w=8, h=10,
      field_cfg=bars("short", overrides=color_by({"Warehouse zone": LIGHT, "In transit": ORANGE})),
      options={**BAR_V, "stacking": "normal", "xTickLabelRotation": 0})
c.add("barchart", "Dynamic range validation - DWH decision vs device flag (readings)", """SELECT validation AS "Outcome",
      count(*) FILTER (WHERE asset_type = 'WarehouseZone') AS "Zone loggers", count(*) FILTER (WHERE asset_type = 'Shipment') AS "Transport loggers"
      FROM trc_live.reading_check WHERE validation <> 'Agree' GROUP BY 1 ORDER BY 1""", w=12, h=8,
      field_cfg=bars("short", overrides=color_by({"Zone loggers": LIGHT, "Transport loggers": ORANGE})),
      options={**BAR_H, "stacking": "normal"},
      desc="'Agree' (the vast majority) is omitted. Missed by device = medicine limit breached but the logger flagged nothing.")
c.add("table", "Where the validation range comes from (dynamic limits)", """SELECT limit_source AS "Limit source",
      asset_type AS "Logger type", count(*) AS "Loggers", min(limit_min_c) || ' .. ' || max(limit_max_c) AS "Range span C"
      FROM bi_trc.device_directory GROUP BY 1, 2 ORDER BY 3 DESC""", w=12, h=8, options=TABLE)


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for board in (o, a, bb, c):
        (OUT / f"{board.uid}.json").write_text(json.dumps(board.json(), indent=2))
        print("wrote", board.uid, len(board.panels), "panels")
