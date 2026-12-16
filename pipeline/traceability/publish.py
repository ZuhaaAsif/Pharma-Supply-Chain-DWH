"""
Phase 3 BI serving layer: DuckDB `trc` mart -> Postgres `bi_trc` schema (read by the Grafana TRC dashboards).

  publish()    snapshot tables replaced in ONE transaction + one row in bi_trc.refresh_log + KPIs frozen in
               bi_trc.kpi_history (a dashboard sees the previous refresh or the new one, never half of each)
  reconcile()  bi_trc totals must equal the mart totals, otherwise the Airflow task fails
"""
from __future__ import annotations

import io
import logging
import re
import time
from pathlib import Path

import pandas as pd

from pipeline import config
from pipeline.db import duck, pg, pg_fetch

log = logging.getLogger(__name__)
DDL = Path(__file__).resolve().parents[2] / "sql" / "08_bi_traceability_postgres.sql"

DEVICE_SQL = """
    SELECT d.device_id, d.asset_type,
           CASE WHEN d.asset_type = 'Shipment' THEN coalesce(v.vehicle_id, d.device_id) || ' · ' || coalesce(v.carrier_name, '?')
                ELSE coalesce(z.storage_zone_id, d.device_id) END AS device_label,
           coalesce(w.warehouse_id, z.warehouse_id), w.warehouse_name, z.storage_zone_id, z.zone_type, v.vehicle_id,
           v.carrier_name, v.transport_mode, v.refrigerated, v.shipment_id, d.limit_min_c, d.limit_max_c,
           d.limit_max_humidity_pct, d.limit_source, d.binding_medicine_id, m.generic_name
    FROM trc.dim_device d
    LEFT JOIN inv.dim_storage_zone z ON z.zone_sk = d.zone_sk AND d.zone_sk <> -1
    LEFT JOIN inv.dim_warehouse w ON w.warehouse_sk = coalesce(z.warehouse_sk, d.warehouse_sk) AND w.warehouse_sk <> -1
    LEFT JOIN trc.dim_vehicle v ON v.vehicle_sk = d.vehicle_sk AND d.vehicle_sk <> -1
    LEFT JOIN mart.dim_medicine m ON m.medicine_id = d.binding_medicine_id AND m.is_current
    WHERE d.device_sk <> -1"""

ZONE_SQL = """
    SELECT a.day, a.warehouse_id, w.warehouse_name, a.storage_zone_id, a.zone_type, a.readings, a.avg_temp_c,
           a.min_temp_c, a.max_temp_c, a.max_humidity_pct, a.max_dev_c, a.excursion_minutes, a.degree_minutes, a.mkt_c,
           a.excursion_hours, a.limit_min_c, a.limit_max_c
    FROM trc.agg_zone_daily a LEFT JOIN inv.dim_warehouse w ON w.warehouse_id = a.warehouse_id ORDER BY 1, 4"""

TRIPS_SQL = """
    SELECT f.shipment_id, any_value(v.vehicle_id), any_value(c.carrier_name), any_value(f.transport_mode),
           bool_or(coalesce(v.refrigerated, FALSE)), min(dd.full_date), max(da.full_date), any_value(pl.plant_name),
           any_value(w.warehouse_id), any_value(w.warehouse_name), string_agg(DISTINCT m.generic_name, ', '),
           bool_or(f.cold_chain_required), count(*), sum(f.shipped_packs), sum(f.batch_value_usd),
           max(f.telemetry_readings), max(f.telemetry_coverage_pct), min(f.min_temp_c), max(f.max_temp_c), max(f.mkt_c),
           max(f.excursion_minutes), max(f.excursions), max(f.max_severity), any_value(f.cold_chain_status),
           bool_and(f.otif), sum(f.freight_cost_usd)
    FROM trc.fact_shipment_traceability f
    JOIN inv.dim_carrier c USING (carrier_sk) JOIN inv.dim_warehouse w USING (warehouse_sk)
    LEFT JOIN inv.dim_plant pl USING (plant_sk) LEFT JOIN mart.dim_medicine m USING (medicine_sk)
    LEFT JOIN trc.dim_vehicle v ON v.vehicle_sk = f.vehicle_sk AND f.vehicle_sk <> -1
    JOIN mart.dim_date dd ON dd.date_key = f.dispatch_date_key LEFT JOIN mart.dim_date da ON da.date_key = f.delivery_date_key
    GROUP BY f.shipment_id ORDER BY 6"""

EXC_SQL = """
    SELECT e.excursion_id, p.asset_type, p.excursion_type, p.severity, p.status,
           CASE WHEN p.asset_type = 'Shipment' THEN coalesce(v.vehicle_id, d.device_id) || ' (' || coalesce(e.shipment_id, '?') || ')'
                ELSE coalesce(z.storage_zone_id, d.device_id) END,
           coalesce(z.warehouse_id, w.warehouse_id), z.storage_zone_id, v.vehicle_id, v.carrier_name, e.shipment_id,
           m.generic_name, e.start_ts, e.end_ts, e.duration_min, e.readings, e.peak_dev, e.peak_value, e.limit_value,
           e.packs_exposed, e.value_exposed_usd, e.detection_latency_s, e.loaded_batch
    FROM trc.fact_excursion_event e JOIN trc.dim_excursion_profile p USING (excursion_profile_sk)
    JOIN trc.dim_device d USING (device_sk)
    LEFT JOIN inv.dim_storage_zone z ON z.zone_sk = e.zone_sk AND e.zone_sk <> -1
    LEFT JOIN inv.dim_warehouse w ON w.warehouse_sk = e.warehouse_sk AND e.warehouse_sk <> -1
    LEFT JOIN trc.dim_vehicle v ON v.vehicle_sk = e.vehicle_sk AND e.vehicle_sk <> -1
    LEFT JOIN mart.dim_medicine m ON m.medicine_sk = e.medicine_sk
    ORDER BY e.start_ts"""

CARRIER_SQL = "SELECT * FROM trc.agg_carrier_monthly ORDER BY month_start, carrier_id, transport_mode"

LINES_SQL = """
    SELECT f.shipment_id, f.shipment_line_number, b.production_batch_id, m.generic_name, pl.plant_name, w.warehouse_id,
           c.carrier_name, f.transport_mode, dd.full_date, dp.full_date, da.full_date, f.delivery_delay_days,
           f.shipped_packs, f.received_packs, f.damaged_packs, f.short_packs, f.on_time, f.in_full, f.otif,
           f.freight_cost_usd, f.freight_cost_per_pack_usd, f.distance_miles, f.exception_reason, f.cold_chain_status
    FROM trc.fact_shipment_traceability f
    LEFT JOIN inv.dim_batch b USING (batch_sk) LEFT JOIN mart.dim_medicine m USING (medicine_sk)
    LEFT JOIN inv.dim_plant pl USING (plant_sk) LEFT JOIN inv.dim_warehouse w USING (warehouse_sk)
    LEFT JOIN inv.dim_carrier c USING (carrier_sk)
    JOIN mart.dim_date dd ON dd.date_key = f.dispatch_date_key LEFT JOIN mart.dim_date dp ON dp.date_key = f.promised_date_key
    LEFT JOIN mart.dim_date da ON da.date_key = f.delivery_date_key
    ORDER BY dd.full_date, f.shipment_id, f.shipment_line_number"""

COLS = {
    "device_directory": ["device_id", "asset_type", "device_label", "warehouse_id", "warehouse_name", "storage_zone_id",
                         "zone_type", "vehicle_id", "carrier_name", "transport_mode", "refrigerated", "shipment_id",
                         "limit_min_c", "limit_max_c", "max_humidity_pct", "limit_source", "binding_medicine_id",
                         "binding_generic_name"],
    "zone_daily": ["day", "warehouse_id", "warehouse_name", "storage_zone_id", "zone_type", "readings", "avg_temp_c",
                   "min_temp_c", "max_temp_c", "max_humidity_pct", "max_dev_c", "excursion_minutes", "degree_minutes",
                   "mkt_c", "excursion_hours", "limit_min_c", "limit_max_c"],
    "vehicle_trips": ["shipment_id", "vehicle_id", "carrier_name", "transport_mode", "refrigerated", "dispatch_date",
                      "delivery_date", "plant_name", "warehouse_id", "warehouse_name", "medicines", "cold_chain_required",
                      "lines", "shipped_packs", "goods_value_usd", "telemetry_readings", "telemetry_coverage_pct",
                      "min_temp_c", "max_temp_c", "mkt_c", "excursion_minutes", "excursions", "max_severity",
                      "cold_chain_status", "otif", "freight_cost_usd"],
    "excursions": ["excursion_id", "asset_type", "excursion_type", "severity", "status", "location_label", "warehouse_id",
                   "storage_zone_id", "vehicle_id", "carrier_name", "shipment_id", "medicine", "start_ts", "end_ts",
                   "duration_min", "readings", "peak_dev", "peak_value", "limit_value", "packs_exposed",
                   "value_exposed_usd", "detection_latency_s", "batch_label"],
    "carrier_monthly": ["month_start", "carrier_id", "carrier_name", "transport_mode", "shipments", "lines",
                        "shipped_packs", "received_packs", "damaged_packs", "on_time_lines", "in_full_lines", "otif_lines",
                        "otif_pct", "on_time_pct", "in_full_pct", "freight_cost_usd", "freight_per_pack_usd",
                        "freight_per_mile_usd", "freight_per_1k_pack_miles_usd", "avg_transit_hours", "avg_delay_days",
                        "excursion_shipments", "monitored_shipments", "excursion_rate_pct"],
    "shipment_lines": ["shipment_id", "shipment_line_number", "production_batch_id", "generic_name", "plant_name",
                       "warehouse_id", "carrier_name", "transport_mode", "dispatch_date", "promised_date", "delivery_date",
                       "delay_days", "shipped_packs", "received_packs", "damaged_packs", "short_packs", "on_time",
                       "in_full", "otif", "freight_cost_usd", "freight_per_pack_usd", "distance_miles",
                       "exception_reason", "cold_chain_status"],
}
SQL = {"device_directory": DEVICE_SQL, "zone_daily": ZONE_SQL, "vehicle_trips": TRIPS_SQL, "excursions": EXC_SQL,
       "carrier_monthly": CARRIER_SQL, "shipment_lines": LINES_SQL}


def _copy(cur, table: str, df: pd.DataFrame) -> None:
    """COPY a frame into a serving table; integer target columns get nullable Int64 (pandas widens int + NULL
    to float64, which Postgres rejects for integer columns)."""
    schema, name = table.split(".")
    cur.execute("""SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s
                   AND data_type IN ('integer', 'bigint', 'smallint')""", (schema, name))
    for (c,) in cur.fetchall():
        if c in df and df[c].dtype.kind == "f":
            df[c] = df[c].round().astype("Int64")
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, na_rep="\\N")
    buf.seek(0)
    cur.copy_expert(f"COPY {table} ({', '.join(df.columns)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf)


def refresh_no_for(label: str) -> int:
    """Phase-3 numbering: everything up to refresh_04 is the Phase-3 base load (0); refresh_05 -> 1, refresh_06 -> 2."""
    m = re.match(r"refresh_(\d+)", label or "")
    rid = int(m.group(1)) if m else 0
    return max(0, rid - (config.PHASE3_FIRST_REFRESH - 1))


def ensure_schema() -> None:
    with pg() as c, c.cursor() as cur:
        cur.execute(DDL.read_text())


def _kpis(con, window_from, through) -> list[tuple[str, str, float | None]]:
    """Headline KPIs: carrier performance and cold-chain integrity over the newest quarter ('All' + per carrier)."""
    ship = con.execute("""
        SELECT coalesce(c.carrier_name, 'All') seg,
               100.0 * avg(f.otif::INT) otif_pct, 100.0 * avg(f.on_time::INT) on_time_pct,
               100.0 * avg(f.in_full::INT) in_full_pct, sum(f.freight_cost_usd) freight_cost_usd,
               sum(f.freight_cost_usd) / sum(f.shipped_packs) freight_per_pack_usd,
               1000 * sum(f.freight_cost_usd) / sum(f.shipped_packs * f.distance_miles) freight_per_1k_pack_miles_usd,
               count(DISTINCT f.shipment_id) shipments,
               100.0 * count(DISTINCT f.shipment_id) FILTER (WHERE f.cold_chain_status = 'Intact')
                     / nullif(count(DISTINCT f.shipment_id) FILTER (WHERE f.cold_chain_status <> 'No telemetry'), 0)
                     cold_chain_intact_pct,
               count(DISTINCT f.shipment_id) FILTER (WHERE f.cold_chain_status LIKE 'Excursion%') excursion_shipments
        FROM trc.fact_shipment_traceability f JOIN inv.dim_carrier c USING (carrier_sk)
        JOIN mart.dim_date dd ON dd.date_key = f.dispatch_date_key
        WHERE dd.full_date BETWEEN ? AND ? GROUP BY ROLLUP (c.carrier_name)""", [window_from, through]).df()
    exc = con.execute("""
        SELECT 'All' seg, count(*) excursions, count(*) FILTER (WHERE p.severity = 'Critical') critical_excursions,
               count(*) FILTER (WHERE p.asset_type = 'Shipment') transit_excursions,
               count(*) FILTER (WHERE p.asset_type = 'WarehouseZone') zone_excursions,
               sum(e.duration_min) excursion_minutes, sum(e.value_exposed_usd) value_exposed_usd,
               median(e.detection_latency_s) median_detection_latency_s
        FROM trc.fact_excursion_event e JOIN trc.dim_excursion_profile p USING (excursion_profile_sk)
        WHERE CAST(e.start_ts AS DATE) BETWEEN ? AND ?""", [window_from, through]).df()
    tir = con.execute("""
        SELECT 'All' seg, 100.0 - 100.0 * sum(h.excursion_minutes) / nullif(sum(h.readings * 180.0), 0) zone_time_in_range_pct,
               10000.0 / (-ln(sum(h.mkt_acc) FILTER (WHERE z.zone_type LIKE 'Cold%')
                              / sum(h.valid_readings) FILTER (WHERE z.zone_type LIKE 'Cold%'))) - 273.15 cold_zone_mkt_c,
               10000.0 / (-ln(sum(h.mkt_acc) FILTER (WHERE z.zone_type NOT LIKE 'Cold%')
                              / sum(h.valid_readings) FILTER (WHERE z.zone_type NOT LIKE 'Cold%'))) - 273.15 ambient_zone_mkt_c
        FROM trc.fact_thermal_exposure_hourly h JOIN inv.dim_storage_zone z USING (zone_sk)
        WHERE h.zone_sk <> -1 AND CAST(h.hour_start AS DATE) BETWEEN ? AND ?""", [window_from, through]).df()
    out = []
    for df in (ship, exc, tir):
        for _, r in df.iterrows():
            for k in df.columns:
                if k != "seg":
                    out.append((k, r["seg"], None if pd.isna(r[k]) else float(r[k])))
    return out


def _read_mart() -> dict:
    with duck(read_only=True) as con:
        con.execute("SET TimeZone = 'UTC'")
        latest = con.execute("""SELECT max(l) FROM (SELECT max(loaded_batch) l FROM trc.fact_sensor_reading
                                UNION ALL SELECT max(loaded_batch) FROM trc.fact_shipment_traceability)""").fetchone()[0] or "base"
        data_from, through = con.execute("""
            SELECT min(CAST(event_ts AS DATE)) FILTER (WHERE loaded_batch = ?), max(CAST(event_ts AS DATE))
            FROM trc.fact_sensor_reading""", [latest]).fetchone()
        # transit traces of shipments dispatched at the end of a quarter run a few days past it: KPI windows are the
        # calendar quarter of the newest batch, not "last reading - 3 months"
        win = next((r for r in config.REFRESHES.values() if r["label"] == latest), None)
        kpi_through = min(pd.Timestamp(through), pd.Timestamp(win["end"])).date() if win else through
        window_from = (pd.Timestamp(kpi_through) - pd.DateOffset(months=2)).to_period("M").to_timestamp().date()
        m = {"latest": latest, "data_from": data_from, "data_through": through, "window_from": window_from,
             "labels": ",".join(r[0] for r in con.execute(
                 "SELECT DISTINCT loaded_batch FROM trc.fact_sensor_reading ORDER BY 1").fetchall() if r[0]),
             "kpis": _kpis(con, window_from, kpi_through),
             "counts": con.execute("""SELECT (SELECT count(*) FROM trc.fact_sensor_reading),
                                             (SELECT count(*) FROM trc.fact_thermal_exposure_hourly),
                                             (SELECT count(*) FROM trc.fact_excursion_event),
                                             (SELECT count(*) FROM trc.fact_shipment_traceability)""").fetchone()}
        for k, sql in SQL.items():
            df = con.execute(sql).df()
            df.columns = COLS[k]
            m[k] = df
        return m


def publish(dag_run_id: str | None = None) -> dict:
    t0 = time.perf_counter()
    ensure_schema()
    m = _read_mart()
    rno = refresh_no_for(m["latest"])
    with pg() as c, c.cursor() as cur:                       # ONE transaction: all-or-nothing
        for k in SQL:
            cur.execute(f"TRUNCATE bi_trc.{k}")
            _copy(cur, f"bi_trc.{k}", m[k])
        cur.execute("DELETE FROM bi_trc.kpi_history WHERE refresh_no = %s", (rno,))
        cur.executemany("""INSERT INTO bi_trc.kpi_history (refresh_no, latest_label, published_at, kpi, segment, value)
                           VALUES (%s, %s, now(), %s, %s, %s)""", [(rno, m["latest"], *k) for k in m["kpis"]])
        rd, hr, ex, sl = m["counts"]
        cur.execute("""
            INSERT INTO bi_trc.refresh_log (refresh_no, published_at, batch_labels, latest_label, data_from, data_through,
                   reading_rows, hourly_rows, excursion_rows, shipment_lines, publish_seconds, dag_run_id)
            VALUES (%s, now(), %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (refresh_no) DO UPDATE SET published_at = now(), batch_labels = EXCLUDED.batch_labels,
                   latest_label = EXCLUDED.latest_label, data_from = EXCLUDED.data_from,
                   data_through = EXCLUDED.data_through, reading_rows = EXCLUDED.reading_rows,
                   hourly_rows = EXCLUDED.hourly_rows, excursion_rows = EXCLUDED.excursion_rows,
                   shipment_lines = EXCLUDED.shipment_lines, publish_seconds = EXCLUDED.publish_seconds,
                   dag_run_id = EXCLUDED.dag_run_id""",
                    (rno, m["labels"], m["latest"], m["data_from"] if rno else None, m["data_through"], rd, hr, ex, sl,
                     time.perf_counter() - t0, dag_run_id))
    res = {"refresh_no": rno, "latest_label": m["latest"], "data_through": str(m["data_through"]),
           **{f"{k}_rows": len(m[k]) for k in SQL}, "kpis": len(m["kpis"]),
           "publish_seconds": round(time.perf_counter() - t0, 2)}
    log.info("TRC BI publish: %s", res)
    return res


def reconcile() -> dict:
    """Serving layer == mart: shipment lines, OTIF lines, freight, excursion episodes and zone readings."""
    with duck(read_only=True) as con:
        mart = con.execute("""
            SELECT (SELECT count(*) FROM trc.fact_shipment_traceability),
                   (SELECT count(*) FILTER (WHERE otif) FROM trc.fact_shipment_traceability),
                   (SELECT round(sum(freight_cost_usd), 2) FROM trc.fact_shipment_traceability),
                   (SELECT count(*) FROM trc.fact_excursion_event),
                   (SELECT sum(readings) FROM trc.agg_zone_daily)""").fetchone()
    bi = pg_fetch("""SELECT (SELECT count(*) FROM bi_trc.shipment_lines), (SELECT sum(otif_lines) FROM bi_trc.carrier_monthly),
                            (SELECT round(sum(freight_cost_usd)::numeric, 2) FROM bi_trc.shipment_lines),
                            (SELECT count(*) FROM bi_trc.excursions), (SELECT sum(readings) FROM bi_trc.zone_daily)""")[0]
    keys = ["shipment_lines", "otif_lines", "freight_usd", "excursions", "zone_readings"]
    res = {**{f"mart_{k}": float(v or 0) for k, v in zip(keys, mart)}, **{f"bi_{k}": float(v or 0) for k, v in zip(keys, bi)}}
    bad = [k for k in keys if abs(res[f"mart_{k}"] - res[f"bi_{k}"]) > 0.01]
    if bad:
        raise ValueError(f"TRC BI reconciliation failed on {bad}: {res}")
    return res
