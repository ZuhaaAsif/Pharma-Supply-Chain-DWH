"""
Phase 3 - speed layer (Postgres trc_live) + staging (silver) -> End-to-End Traceability & Cold-Chain mart
(DuckDB schema `trc`, gold / batch layer).

INCREMENTAL and append-only like the other marts:
  * validated readings      trc_live.reading_check above the stg_id watermark -> fact_sensor_reading, one
                            event-month partition at a time in date order (zone maps), every partition logged
  * hourly exposure         trc_live.hourly_exposure rows UPDATED since the last load replace their logger-hour
                            (a late micro-batch can add readings to an hour already in the mart)
  * excursion episodes      accumulating snapshot: an episode that was Open last time is REPLACED when it closes
  * shipment lines          staging.stg_delivery above the _stg_id watermark are inserted; the telemetry verdict
                            of every shipment that received new readings (or is new) is recomputed
Conformed dimensions come from the SDI and inventory marts (same DuckDB file): mart.dim_date, mart.dim_medicine
(SCD2, effective-dated join), inv.dim_warehouse / dim_storage_zone / dim_carrier / dim_plant / dim_batch.
Zone loggers whose zone never appears in the WMS snapshot are added to the conformed inv.dim_storage_zone.

cold_chain_status of a shipment line (telemetry inside dispatch .. actual delivery + 1 day):
  No telemetry | Intact | Excursion - QA review (Minor/Major) | Excursion - reject candidate (any Critical)
"""
from __future__ import annotations

import logging
import tempfile
import time
from pathlib import Path

from pipeline import config
from pipeline.db import duck
from pipeline.inventory.transform import _copy_to_duck, dk

log = logging.getLogger(__name__)
DDL = Path(__file__).resolve().parents[2] / "sql" / "07_traceability_mart_ddl.sql"
DAY_PARTS = [(h, f"{h:02d}:00", "Night" if h < 6 else "Morning" if h < 12 else "Afternoon" if h < 18 else "Evening")
             for h in range(24)]
NEAR_LIMIT_C = 0.5   # an hour within 0.5 C of a limit (without breaching) is "Near limit"


def _wm(con, key: str) -> tuple[int, object]:
    r = con.execute("SELECT last_id, last_ts FROM trc.etl_watermark WHERE source_key = ?", [key]).fetchone()
    return (r[0], r[1]) if r else (0, None)


def _set_wm(con, key: str, last_id: int | None = None, last_ts=None) -> None:
    con.execute("INSERT OR REPLACE INTO trc.etl_watermark VALUES (?, ?, ?, current_timestamp)", [key, last_id, last_ts])


# --------------------------------------------------------------------------- setup
def init_trc(con) -> None:
    for schema, table in (("mart", "dim_medicine"), ("inv", "dim_carrier")):
        if not con.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = ? AND table_name = ?",
                           [schema, table]).fetchone()[0]:
            raise RuntimeError(f"conformed {schema}.{table} not found - run the SDI and inventory pipelines first")
    con.execute(DDL.read_text())
    if con.execute("SELECT count(*) FROM trc.dim_hour").fetchone()[0] == 0:
        con.executemany("INSERT INTO trc.dim_hour VALUES (?, ?, ?)", DAY_PARTS)
    unknowns = {
        "dim_device": ("device_sk", "(-1, 'UNKNOWN', 'Unknown', 'Unknown', NULL, -1, -1, -1, NULL, NULL, NULL, NULL, NULL, "
                                    "NULL, NULL, NULL)"),
        "dim_vehicle": ("vehicle_sk", "(-1, 'N/A', NULL, -1, NULL, 'Not in transit', 'n/a', NULL, NULL, NULL)"),
        "dim_reading_profile": ("reading_profile_sk", "(-1, 'Unknown', NULL, NULL, 'Unknown', NULL, 'UNKNOWN')"),
        "dim_excursion_profile": ("excursion_profile_sk", "(-1, 'Unknown', 'Unknown', 'Unknown', 'Unknown', 'UNKNOWN')"),
    }
    for t, (sk, v) in unknowns.items():
        if con.execute(f"SELECT count(*) FROM trc.{t} WHERE {sk} = -1").fetchone()[0] == 0:
            con.execute(f"INSERT INTO trc.{t} VALUES {v}")


# --------------------------------------------------------------------------- extract
def pull(con, tmp: str) -> dict:
    rc_wm, _ = _wm(con, "reading_check")
    _, he_ts = _wm(con, "hourly_exposure")
    dl_wm, _ = _wm(con, "delivery")
    n = {"in_readings": _copy_to_duck(con, f"SELECT * FROM trc_live.reading_check WHERE stg_id > {rc_wm} ORDER BY stg_id",
                                      "inc_rc", tmp)}
    he_filter = f"WHERE updated_at > TIMESTAMPTZ '{he_ts}' - INTERVAL '1 second'" if he_ts else ""
    n["in_hours"] = _copy_to_duck(con, f"SELECT * FROM trc_live.hourly_exposure {he_filter}", "inc_he", tmp)
    n["in_excursions"] = _copy_to_duck(con, "SELECT * FROM trc_live.excursion_event", "all_ex", tmp)
    n["in_limits"] = _copy_to_duck(con, "SELECT * FROM trc_live.limits", "lim", tmp)
    n["in_devices"] = _copy_to_duck(con, """SELECT DISTINCT ON (deviceid) deviceid, devicetype, assettype, sourcestream
                                            FROM staging.stg_iot ORDER BY deviceid, _stg_id DESC""", "iot_dev", tmp)
    n["in_delivery"] = _copy_to_duck(con, f"SELECT * FROM staging.stg_delivery WHERE _stg_id > {dl_wm} ORDER BY _stg_id",
                                     "inc_delivery", tmp)
    # every shipment header (all lines) - vehicles of loggers whose shipment was loaded in an earlier run
    _copy_to_duck(con, """SELECT shipmentid, min(carrierid) carrierid, min(transportmode) transportmode,
                                 bool_or(coldchainrequiredflag = 'Y') cold FROM staging.stg_delivery GROUP BY 1""",
                  "ship_hdr", tmp)
    return n


# --------------------------------------------------------------------------- dimensions
def load_dims(con) -> dict:
    # zone loggers in zones the WMS never reported -> extend the conformed zone dimension
    z = con.execute("""
        INSERT INTO inv.dim_storage_zone
        SELECT nextval('inv.seq_zone'), l.storage_zone_id, l.warehouse_id, coalesce(w.warehouse_sk, -1),
               CASE WHEN l.storage_zone_id LIKE '%COLD%' THEN '2-8 C' ELSE '15-25 C' END,
               CASE WHEN l.storage_zone_id LIKE '%COLD%' THEN 'Cold chain (2-8 C)' ELSE 'Ambient (15-25 C)' END
        FROM (SELECT DISTINCT storage_zone_id, warehouse_id FROM lim WHERE storage_zone_id IS NOT NULL) l
        LEFT JOIN inv.dim_warehouse w ON w.warehouse_id = l.warehouse_id
        WHERE NOT EXISTS (SELECT 1 FROM inv.dim_storage_zone d WHERE d.storage_zone_id = l.storage_zone_id)""").fetchone()[0]
    # vehicles: one conveyance per transport logger; carrier/mode known once the shipment's delivery row is staged
    con.execute("""
        CREATE OR REPLACE TEMP TABLE veh_in AS
        SELECT 'VEH-' || regexp_extract(l.device_id, '(\\d+)$', 1) vehicle_id, l.device_id, coalesce(c.carrier_sk, -1) csk,
               h.carrierid, c.carrier_name, h.transportmode, coalesce(h.cold, FALSE) OR h.transportmode ILIKE '%refrig%' refr,
               l.shipment_id
        FROM lim l LEFT JOIN ship_hdr h ON h.shipmentid = l.shipment_id
        LEFT JOIN inv.dim_carrier c ON c.carrier_id = h.carrierid
        WHERE l.asset_type = 'Shipment'""")
    con.execute("""UPDATE trc.dim_vehicle v SET carrier_sk = n.csk, carrier_id = n.carrierid, carrier_name = n.carrier_name,
                          transport_mode = n.transportmode, refrigerated = n.refr, shipment_id = n.shipment_id
                   FROM veh_in n WHERE v.vehicle_id = n.vehicle_id AND v.carrier_sk = -1 AND n.csk <> -1""")
    nv = con.execute("""INSERT INTO trc.dim_vehicle
                        SELECT nextval('trc.seq_vehicle'), vehicle_id, device_id, csk, carrierid, coalesce(carrier_name, 'Unknown'),
                               coalesce(transportmode, 'Unknown'), refr, shipment_id, NULL
                        FROM veh_in n WHERE NOT EXISTS (SELECT 1 FROM trc.dim_vehicle v WHERE v.vehicle_id = n.vehicle_id)
                        ORDER BY vehicle_id""").fetchone()[0]
    # devices (SCD1: limits / last reading overwrite)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE dev_in AS
        SELECT l.device_id, d.devicetype, l.asset_type, d.sourcestream, coalesce(w.warehouse_sk, -1) wsk,
               coalesce(z.zone_sk, -1) zsk, coalesce(v.vehicle_sk, -1) vsk, l.temp_min_c, l.temp_max_c, l.max_humidity_pct,
               l.limit_source, l.binding_medicine_id, r.first_ts, r.last_ts
        FROM lim l LEFT JOIN iot_dev d ON d.deviceid = l.device_id
        LEFT JOIN inv.dim_warehouse w ON w.warehouse_id = l.warehouse_id
        LEFT JOIN inv.dim_storage_zone z ON z.storage_zone_id = l.storage_zone_id
        LEFT JOIN trc.dim_vehicle v ON v.telematics_device_id = l.device_id
        LEFT JOIN (SELECT device_id, min(event_ts)::TIMESTAMPTZ first_ts, max(event_ts)::TIMESTAMPTZ last_ts  -- an empty
                   FROM inc_rc GROUP BY 1) r                     -- increment reads back as VARCHAR
               ON r.device_id = l.device_id""")
    con.execute("""UPDATE trc.dim_device d SET warehouse_sk = n.wsk, zone_sk = n.zsk, vehicle_sk = n.vsk,
                          limit_min_c = n.temp_min_c, limit_max_c = n.temp_max_c, limit_max_humidity_pct = n.max_humidity_pct,
                          limit_source = n.limit_source, binding_medicine_id = n.binding_medicine_id,
                          first_reading_ts = coalesce(least(d.first_reading_ts, n.first_ts), d.first_reading_ts, n.first_ts),
                          last_reading_ts = coalesce(greatest(d.last_reading_ts, n.last_ts), d.last_reading_ts, n.last_ts)
                   FROM dev_in n WHERE d.device_id = n.device_id""")
    nd = con.execute("""INSERT INTO trc.dim_device
                        SELECT nextval('trc.seq_device'), device_id, devicetype, asset_type, sourcestream, wsk, zsk, vsk,
                               temp_min_c, temp_max_c, max_humidity_pct, limit_source, binding_medicine_id, first_ts, last_ts,
                               NULL
                        FROM dev_in n WHERE NOT EXISTS (SELECT 1 FROM trc.dim_device d WHERE d.device_id = n.device_id)
                        ORDER BY device_id""").fetchone()[0]
    con.execute("""INSERT INTO trc.dim_reading_profile
                   SELECT nextval('trc.seq_reading_profile'), q, dop, late, val, ooo, h
                   FROM (SELECT DISTINCT reading_quality q, door_open dop, late_arrival late, validation val, out_of_order ooo,
                                md5(concat_ws('|', reading_quality, door_open, late_arrival, validation, out_of_order)) h
                         FROM inc_rc) n
                   WHERE NOT EXISTS (SELECT 1 FROM trc.dim_reading_profile p WHERE p.profile_hash = n.h)""")
    con.execute("""INSERT INTO trc.dim_excursion_profile
                   SELECT nextval('trc.seq_excursion_profile'), t, s, st, a, h
                   FROM (SELECT DISTINCT excursion_type t, severity s, status st, asset_type a,
                                md5(concat_ws('|', excursion_type, severity, status, asset_type)) h FROM all_ex) n
                   WHERE NOT EXISTS (SELECT 1 FROM trc.dim_excursion_profile p WHERE p.profile_hash = n.h)""")
    return {"zones_added": z, "vehicles_added": nv, "devices_added": nd}


# --------------------------------------------------------------------------- facts
def load_fact_sensor_reading(con) -> dict:
    months = [r[0] for r in con.execute(
        "SELECT DISTINCT date_trunc('month', event_ts)::DATE FROM inc_rc ORDER BY 1").fetchall()]
    total = 0
    for mo in months:
        t0 = time.perf_counter()
        n = con.execute(f"""
            INSERT INTO trc.fact_sensor_reading
            SELECT r.sensor_reading_id, r.stg_id, {dk('r.event_ts')}, hour(r.event_ts), coalesce(d.device_sk, -1),
                   coalesce(d.vehicle_sk, -1), coalesce(d.warehouse_sk, -1), coalesce(d.zone_sk, -1), coalesce(m.medicine_sk, -1),
                   coalesce(p.reading_profile_sk, -1), r.shipment_id, r.excursion_id, r.event_ts, r.ingest_ts, r.processed_at,
                   r.temperature_c, r.humidity_pct, r.shock_g, r.battery_pct, r.temp_min_c, r.temp_max_c, r.max_humidity_pct,
                   r.temp_dev_c, r.interval_min, r.dwh_temp_breach, r.dwh_hum_breach, ?, r.batch_label
            FROM (SELECT * FROM inc_rc WHERE date_trunc('month', event_ts) = ?) r
            LEFT JOIN trc.dim_device d ON d.device_id = r.device_id
            LEFT JOIN trc.dim_reading_profile p ON p.profile_hash = md5(concat_ws('|', r.reading_quality, r.door_open,
                                                                                    r.late_arrival, r.validation, r.out_of_order))
            LEFT JOIN mart.dim_medicine m ON m.medicine_id = d.binding_medicine_id
                 AND CAST(r.event_ts AS DATE) BETWEEN m.effective_from AND m.effective_to
            ORDER BY r.event_ts, r.device_id""", [mo, mo]).fetchone()[0]
        labels = ",".join(r[0] for r in con.execute(
            "SELECT DISTINCT batch_label FROM inc_rc WHERE date_trunc('month', event_ts) = ? ORDER BY 1", [mo]).fetchall()
            if r[0])
        con.execute("INSERT INTO trc.etl_partition_log VALUES (current_timestamp, ?, ?, ?, ?)",
                    [mo, labels, n, time.perf_counter() - t0])
        total += n
    return {"fact_reading_rows": total, "partitions": len(months)}


def load_fact_hourly(con) -> int:
    con.execute("""DELETE FROM trc.fact_thermal_exposure_hourly f USING (
                       SELECT d.device_sk, h.hour_start FROM inc_he h JOIN trc.dim_device d ON d.device_id = h.device_id) x
                   WHERE f.device_sk = x.device_sk AND f.hour_start = x.hour_start""")
    return con.execute(f"""
        INSERT INTO trc.fact_thermal_exposure_hourly
        SELECT coalesce(d.device_sk, -1), {dk('h.hour_start')}, hour(h.hour_start), h.hour_start,
               coalesce(d.warehouse_sk, -1), coalesce(d.zone_sk, -1), coalesce(d.vehicle_sk, -1), h.shipment_id,
               h.readings, h.valid_readings, h.temp_sum / nullif(h.valid_readings, 0), h.temp_min_c, h.temp_max_c,
               h.hum_sum / nullif(h.valid_readings, 0), h.hum_max_pct, h.temp_breach_readings, h.hum_breach_readings,
               h.excursion_minutes, h.degree_minutes, h.max_dev_c, h.mkt_acc,
               CASE WHEN h.valid_readings > 0 THEN 10000.0 / (-ln(h.mkt_acc / h.valid_readings)) - 273.15 END,
               h.door_open_readings, h.max_shock_g, h.limit_min_c, h.limit_max_c,
               CASE WHEN h.temp_breach_readings + h.hum_breach_readings > 0 THEN 'Excursion'
                    WHEN h.temp_max_c > h.limit_max_c - {NEAR_LIMIT_C} OR h.temp_min_c < h.limit_min_c + {NEAR_LIMIT_C}
                    THEN 'Near limit' ELSE 'In range' END
        FROM inc_he h LEFT JOIN trc.dim_device d ON d.device_id = h.device_id
        ORDER BY h.hour_start, d.device_sk""").fetchone()[0]


def load_fact_excursion(con) -> int:
    con.execute("DELETE FROM trc.fact_excursion_event WHERE excursion_id IN (SELECT excursion_id FROM all_ex)")
    return con.execute(f"""
        INSERT INTO trc.fact_excursion_event
        WITH zone_stock AS (            -- packs + value sitting in the zone on the day the excursion started
            SELECT f.zone_sk, f.snapshot_date_key, sum(f.closing_packs) packs, sum(f.stock_value_usd) val
            FROM inv.fact_inventory_snapshot f GROUP BY ALL),
        ship_goods AS (
            SELECT s.shipmentid, sum(s.shippedquantitypacks) packs, sum(s.shippedquantitypacks * m.wholesale_price_usd) val
            FROM (SELECT DISTINCT shipmentid, shipmentlinenumber, medicineid, shippedquantitypacks, dispatchdate
                  FROM inv_ship_lines) s
            LEFT JOIN mart.dim_medicine m ON m.medicine_id = s.medicineid AND s.dispatchdate BETWEEN m.effective_from
                                                                            AND m.effective_to
            GROUP BY 1)
        SELECT e.excursion_id, coalesce(d.device_sk, -1), coalesce(d.vehicle_sk, -1), coalesce(d.warehouse_sk, -1),
               coalesce(d.zone_sk, -1), coalesce(m.medicine_sk, -1), coalesce(p.excursion_profile_sk, -1), e.shipment_id,
               {dk('e.start_ts')}, {dk('e.end_ts')}, e.start_ts, e.end_ts, e.last_breach_ts, e.detected_at, e.readings,
               e.duration_min, e.peak_dev, e.peak_value, e.limit_value, e.detection_latency_s,
               coalesce(sg.packs, zs.packs), coalesce(sg.val, zs.val), e.batch_label
        FROM all_ex e
        LEFT JOIN trc.dim_device d ON d.device_id = e.device_id
        LEFT JOIN trc.dim_excursion_profile p ON p.profile_hash = md5(concat_ws('|', e.excursion_type, e.severity, e.status,
                                                                                  e.asset_type))
        LEFT JOIN mart.dim_medicine m ON m.medicine_id = d.binding_medicine_id
             AND CAST(e.start_ts AS DATE) BETWEEN m.effective_from AND m.effective_to
        LEFT JOIN ship_goods sg ON sg.shipmentid = e.shipment_id
        LEFT JOIN zone_stock zs ON zs.zone_sk = d.zone_sk AND zs.snapshot_date_key = {dk('e.start_ts')}
        ORDER BY e.start_ts""").fetchone()[0]


def load_fact_shipment(con, tmp: str) -> dict:
    new = con.execute(f"""
        INSERT INTO trc.fact_shipment_traceability
        SELECT x.shipmentid, x.shipmentlinenumber, CAST(x.sscc18 AS VARCHAR), x.sealnumber,
               coalesce(b.batch_sk, -1), coalesce(m.medicine_sk, -1), coalesce(p.plant_sk, -1), coalesce(w.warehouse_sk, -1),
               coalesce(c.carrier_sk, -1), -1,
               {dk('x.dispatchdate')}, {dk('x.promiseddeliverydate')}, {dk('x.actualdeliverydate')},
               x.transportmode, x.coldchainrequiredflag = 'Y', x.temperaturemonitoringrequiredflag = 'Y',
               x.shippedquantitypacks, x.receivedquantitypacks, x.damagedquantitypacks, x.shortquantitypacks,
               x.distancemiles, x.transithours, datediff('day', x.promiseddeliverydate, x.actualdeliverydate),
               x.freightcostusd, x.freightcostperpackusd, x.freightcostusd / nullif(x.distancemiles, 0),
               x.ontimedeliveryflag = 'Y', x.infulldeliveryflag = 'Y', x.otifflag = 'Y', x.shipmentstatus,
               coalesce(nullif(x.deliveryexceptionreason, 'None'), 'None'), x.proofofdeliveryflag = 'Y',
               x.temperatureexcursionflag = 'Y',
               NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
               x.shippedquantitypacks * m.wholesale_price_usd, x._batch_label
        FROM (SELECT * FROM inc_delivery QUALIFY row_number() OVER (PARTITION BY shipmentid, shipmentlinenumber
                                                                     ORDER BY _stg_id DESC) = 1) x
        LEFT JOIN inv.dim_batch b ON b.production_batch_id = x.productionbatchid
        LEFT JOIN inv.dim_plant p ON p.plant_id = x.originplantid
        LEFT JOIN inv.dim_warehouse w ON w.warehouse_id = x.destinationwarehouseid
        LEFT JOIN inv.dim_carrier c ON c.carrier_id = x.carrierid
        LEFT JOIN mart.dim_medicine m ON m.medicine_id = x.medicineid
             AND x.dispatchdate BETWEEN m.effective_from AND m.effective_to
        WHERE NOT EXISTS (SELECT 1 FROM trc.fact_shipment_traceability f
                          WHERE f.shipment_id = x.shipmentid AND f.shipment_line_number = x.shipmentlinenumber)
        ORDER BY x.dispatchdate""").fetchone()[0]
    # telemetry verdict for new shipments + shipments whose logger sent new readings / whose episodes changed
    con.execute("""CREATE OR REPLACE TEMP TABLE touched AS
                   SELECT DISTINCT shipmentid AS shipment_id FROM inc_delivery
                   UNION SELECT DISTINCT shipment_id FROM inc_rc WHERE shipment_id IS NOT NULL
                   UNION SELECT DISTINCT shipment_id FROM all_ex WHERE shipment_id IS NOT NULL""")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE ship_tel AS
        WITH win AS (
            SELECT f.shipment_id, min(dd.full_date) disp, max(coalesce(da.full_date, dd.full_date + 7)) deliv,
                   max(f.transit_hours) transit_h
            FROM trc.fact_shipment_traceability f JOIN touched t USING (shipment_id)
            JOIN mart.dim_date dd ON dd.date_key = f.dispatch_date_key
            LEFT JOIN mart.dim_date da ON da.date_key = f.delivery_date_key
            GROUP BY 1),
        r AS (
            SELECT w.shipment_id, any_value(r.vehicle_sk) vsk, count(*) n, min(r.temperature_c) tmin, max(r.temperature_c) tmax,
                   sum(r.interval_min) FILTER (WHERE r.temp_breach OR r.humidity_breach) exc_min,
                   sum(r.temp_dev_c * r.interval_min) deg_min,
                   10000.0 / (-ln(avg(exp(-10000.0 / (r.temperature_c + 273.15))))) - 273.15 mkt,
                   (epoch(max(r.event_ts)) - epoch(min(r.event_ts))) / 3600.0 + 1 hrs
            FROM win w JOIN trc.fact_sensor_reading r ON r.shipment_id = w.shipment_id
                 AND CAST(r.event_ts AS DATE) BETWEEN w.disp AND w.deliv + 1
            GROUP BY 1),
        e AS (
            SELECT shipment_id, count(*) n,
                   CASE max(CASE severity WHEN 'Critical' THEN 3 WHEN 'Major' THEN 2 ELSE 1 END)
                        WHEN 3 THEN 'Critical' WHEN 2 THEN 'Major' WHEN 1 THEN 'Minor' END sev
            FROM all_ex WHERE shipment_id IN (SELECT shipment_id FROM win) GROUP BY 1)
        SELECT w.shipment_id, coalesce(r.vsk, -1) vsk, coalesce(r.n, 0) n, r.hrs,
               least(100.0, 100.0 * r.hrs / nullif(w.transit_h, 0)) cov, r.tmin, r.tmax, r.mkt,
               coalesce(r.exc_min, 0) exc_min, coalesce(r.deg_min, 0) deg_min, coalesce(e.n, 0) ex_n, e.sev,
               CASE WHEN coalesce(r.n, 0) = 0 THEN 'No telemetry'
                    WHEN e.sev = 'Critical' THEN 'Excursion - reject candidate'
                    WHEN e.sev IS NOT NULL THEN 'Excursion - QA review' ELSE 'Intact' END status
        FROM win w LEFT JOIN r USING (shipment_id) LEFT JOIN e USING (shipment_id)""")
    upd = con.execute("""
        UPDATE trc.fact_shipment_traceability f SET vehicle_sk = t.vsk, telemetry_readings = t.n, telemetry_hours = t.hrs,
               telemetry_coverage_pct = t.cov, min_temp_c = t.tmin, max_temp_c = t.tmax, mkt_c = t.mkt,
               excursion_minutes = t.exc_min, degree_minutes = t.deg_min, excursions = t.ex_n, max_severity = t.sev,
               cold_chain_status = t.status
        FROM ship_tel t WHERE f.shipment_id = t.shipment_id""").fetchone()[0]
    # telemetry that names a shipment but falls outside its dispatch..delivery window (data-quality metric)
    orphan = con.execute("""
        SELECT count(*) FROM inc_rc r
        WHERE r.shipment_id IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM trc.fact_shipment_traceability f JOIN mart.dim_date dd ON dd.date_key = f.dispatch_date_key
            LEFT JOIN mart.dim_date da ON da.date_key = f.delivery_date_key
            WHERE f.shipment_id = r.shipment_id
              AND CAST(r.event_ts AS DATE) BETWEEN dd.full_date AND coalesce(da.full_date, dd.full_date + 7) + 1)""").fetchone()[0]
    return {"fact_shipment_lines_new": new, "shipment_lines_reassessed": upd, "orphan_transit_readings": orphan}


def refresh_aggregates(con) -> dict:
    con.execute("DELETE FROM trc.agg_zone_daily")
    nz = con.execute("""
        INSERT INTO trc.agg_zone_daily
        SELECT CAST(h.hour_start AS DATE), z.warehouse_id, z.storage_zone_id, z.zone_type, sum(h.readings),
               sum(h.avg_temp_c * h.valid_readings) / nullif(sum(h.valid_readings), 0), min(h.min_temp_c), max(h.max_temp_c),
               max(h.max_humidity_pct), max(h.max_dev_c), sum(h.excursion_minutes), sum(h.degree_minutes),
               10000.0 / (-ln(sum(h.mkt_acc) / nullif(sum(h.valid_readings), 0))) - 273.15,
               count(*) FILTER (WHERE h.exposure_status = 'Excursion'), max(h.limit_min_c), min(h.limit_max_c)
        FROM trc.fact_thermal_exposure_hourly h JOIN inv.dim_storage_zone z ON z.zone_sk = h.zone_sk
        WHERE h.zone_sk <> -1 GROUP BY ALL ORDER BY 1, 3""").fetchone()[0]
    con.execute("DELETE FROM trc.agg_carrier_monthly")
    nc = con.execute("""
        INSERT INTO trc.agg_carrier_monthly
        SELECT dd.month_start, c.carrier_id, c.carrier_name, f.transport_mode, count(DISTINCT f.shipment_id), count(*),
               sum(f.shipped_packs), sum(f.received_packs), sum(f.damaged_packs),
               count(*) FILTER (WHERE f.on_time), count(*) FILTER (WHERE f.in_full), count(*) FILTER (WHERE f.otif),
               round(100.0 * count(*) FILTER (WHERE f.otif) / count(*), 2),
               round(100.0 * count(*) FILTER (WHERE f.on_time) / count(*), 2),
               round(100.0 * count(*) FILTER (WHERE f.in_full) / count(*), 2),
               sum(f.freight_cost_usd), sum(f.freight_cost_usd) / nullif(sum(f.shipped_packs), 0),
               sum(f.freight_cost_usd) / nullif(sum(f.distance_miles), 0),
               1000.0 * sum(f.freight_cost_usd) / nullif(sum(f.shipped_packs * f.distance_miles), 0),
               avg(f.transit_hours), avg(f.delivery_delay_days),
               count(DISTINCT f.shipment_id) FILTER (WHERE f.cold_chain_status LIKE 'Excursion%'),
               count(DISTINCT f.shipment_id) FILTER (WHERE f.cold_chain_status <> 'No telemetry'),
               round(100.0 * count(DISTINCT f.shipment_id) FILTER (WHERE f.cold_chain_status LIKE 'Excursion%')
                     / nullif(count(DISTINCT f.shipment_id) FILTER (WHERE f.cold_chain_status <> 'No telemetry'), 0), 2)
        FROM trc.fact_shipment_traceability f JOIN mart.dim_date dd ON dd.date_key = f.dispatch_date_key
        JOIN inv.dim_carrier c ON c.carrier_sk = f.carrier_sk
        GROUP BY ALL ORDER BY 1, 2""").fetchone()[0]
    return {"agg_zone_daily_rows": nz, "agg_carrier_monthly_rows": nc}


def export_gold_parquet(con) -> None:
    gold = config.WAREHOUSE_DIR / "gold" / "trc"
    gold.mkdir(parents=True, exist_ok=True)
    con.execute(f"""COPY (SELECT f.*, year(event_month) AS year, month(event_month) AS month FROM trc.fact_sensor_reading f)
                    TO '{(gold / 'fact_sensor_reading').as_posix()}'
                    (FORMAT parquet, PARTITION_BY (year, month), OVERWRITE_OR_IGNORE)""")
    for t in ("fact_thermal_exposure_hourly", "fact_excursion_event", "fact_shipment_traceability", "agg_carrier_monthly"):
        con.execute(f"COPY trc.{t} TO '{(gold / (t + '.parquet')).as_posix()}' (FORMAT parquet)")


# --------------------------------------------------------------------------- entry point
def load_traceability_mart(export_parquet: bool = True) -> dict:
    t0 = time.perf_counter()
    out: dict = {}
    with duck() as con, tempfile.TemporaryDirectory() as tmp:
        con.execute("SET TimeZone = 'UTC'")   # CSV timestamps from Postgres are UTC; hour/date keys are UTC
        init_trc(con)
        out.update(pull(con, tmp))
        _copy_to_duck(con, "SELECT shipmentid, shipmentlinenumber, medicineid, shippedquantitypacks, dispatchdate "
                           "FROM staging.stg_delivery", "inv_ship_lines", tmp)
        marks = {
            "reading_check": (con.execute("SELECT max(stg_id) FROM inc_rc").fetchone()[0], None),
            "hourly_exposure": (None, con.execute("SELECT max(updated_at) FROM inc_he").fetchone()[0]),
            "delivery": (con.execute("SELECT max(_stg_id) FROM inc_delivery").fetchone()[0], None)}
        labels = ",".join(sorted({r[0] for r in con.execute(
            "SELECT DISTINCT batch_label FROM inc_rc UNION SELECT DISTINCT _batch_label FROM inc_delivery").fetchall()
            if r[0]}))
        con.execute("BEGIN TRANSACTION")
        try:
            out.update(load_dims(con))
            out.update(load_fact_sensor_reading(con))
            out["fact_hourly_rows"] = load_fact_hourly(con)
            out["fact_excursion_rows"] = load_fact_excursion(con)
            out.update(load_fact_shipment(con, tmp))
            out.update(refresh_aggregates(con))
            for k, (i, ts) in marks.items():
                if i is not None or ts is not None:
                    _set_wm(con, k, i, ts)
            con.execute("INSERT INTO trc.etl_load_log VALUES (current_timestamp, 'load_traceability_mart', ?, ?, ?, ?)",
                        [labels, out["in_readings"] + out["in_delivery"],
                         out["fact_reading_rows"] + out["fact_shipment_lines_new"], time.perf_counter() - t0])
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        if export_parquet and out["fact_reading_rows"]:
            export_gold_parquet(con)
        con.execute("CHECKPOINT")
    out["duration_s"] = round(time.perf_counter() - t0, 2)
    out["batch_labels"] = labels
    log.info("traceability mart load: %s", out)
    return out


def reconcile() -> dict:
    """Speed layer and batch layer must agree up to the mart's watermarks (the micro-batch DAG may already have
    processed newer readings): every validated reading once in the fact, hourly readings add up, every episode
    and every staged shipment line present, no reading on an unknown logger."""
    from pipeline.db import pg_fetch
    with duck(read_only=True) as con:
        con.execute("SET TimeZone = 'UTC'")
        rc_wm = con.execute("SELECT last_id FROM trc.etl_watermark WHERE source_key = 'reading_check'").fetchone()[0]
        he_ts = con.execute("SELECT last_ts FROM trc.etl_watermark WHERE source_key = 'hourly_exposure'").fetchone()[0]
        m = con.execute("""SELECT (SELECT count(*) FROM trc.fact_sensor_reading),
                                  (SELECT coalesce(sum(readings), 0) FROM trc.fact_thermal_exposure_hourly),
                                  (SELECT count(*) FROM trc.fact_excursion_event),
                                  (SELECT count(*) FROM trc.fact_shipment_traceability),
                                  (SELECT count(*) FILTER (WHERE temp_breach OR humidity_breach) FROM trc.fact_sensor_reading),
                                  (SELECT count(*) FROM trc.fact_sensor_reading WHERE device_sk = -1),
                                  (SELECT max(processed_at) FROM trc.fact_sensor_reading)""").fetchone()
    pgv = pg_fetch("""SELECT (SELECT count(*) FROM trc_live.reading_check WHERE stg_id <= %(wm)s),
                             (SELECT coalesce(sum(readings), 0) FROM trc_live.hourly_exposure WHERE updated_at <= %(ts)s),
                             (SELECT count(*) FROM trc_live.excursion_event WHERE detected_at <= %(pa)s),
                             (SELECT count(*) FROM (SELECT DISTINCT shipmentid, shipmentlinenumber FROM staging.stg_delivery) s),
                             (SELECT count(*) FILTER (WHERE dwh_temp_breach OR dwh_hum_breach) FROM trc_live.reading_check
                              WHERE stg_id <= %(wm)s)""", {"wm": rc_wm or 0, "ts": he_ts, "pa": m[6]})[0]
    keys = ["readings", "hourly_readings", "excursions", "shipment_lines", "breach_readings"]
    res = {**{f"speed_{k}": int(v) for k, v in zip(keys, pgv)}, **{f"mart_{k}": int(v) for k, v in zip(keys, m[:5])},
           "unknown_logger_rows": int(m[5])}
    if any(res[f"speed_{k}"] != res[f"mart_{k}"] for k in keys) or m[5]:
        raise ValueError(f"traceability reconciliation failed: {res}")
    return res


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(load_traceability_mart())
    print(reconcile())
