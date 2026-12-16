"""
Phase 3 - cold-chain telemetry MICRO-BATCH processor (speed layer, Postgres `trc_live`).

Called every 2 minutes by the trc_telemetry_microbatch DAG. Each micro-batch takes the next
TRC_MICROBATCH_ROWS validated IoT readings from staging.stg_iot (above the _stg_id watermark) and, in ONE
transaction (so an Airflow retry can never double count):

  1. DYNAMIC RANGE VALIDATION - every reading is checked against the limit of the goods it protects,
     not against the number the device sends: a warehouse-zone logger gets the strictest range of the
     medicines stocked in that zone, an in-transit logger the strictest range of the medicines on its
     shipment's lines (Dim_Medicine StorageMin/MaxTempC, MaxHumidityPct). Device payload limits are only a
     fallback (logger seen before its shipment/zone is known). The DWH decision is compared with the
     device's own breach flag -> Agree | Missed by device | Device false alarm | Suspect reading.
  2. STATEFUL STREAM PROCESSING - per-logger state (last reading time, open excursion) is carried in
     trc_live.device_state between micro-batches, so an excursion that starts in one micro-batch and ends
     in the next is ONE episode, and every reading knows the interval it represents.
  3. HOURLY THERMAL EXPOSURE - device x clock-hour aggregates are UPSERTED (additive measures only:
     readings, sums, breach minutes, degree-minutes, MKT accumulator, min/max) into trc_live.hourly_exposure.
  4. EXCURSION EPISODES - consecutive breach readings of a logger form an episode (open -> closed) with
     duration, peak deviation and severity; open episodes are the live alerts.
  5. METRICS - one row per micro-batch in ops.trc_microbatch_log (throughput, freshness, backlog).

Conventions / assumptions (also in the report):
  * interval_min = minutes since the logger's previous reading, capped at 180 (zone loggers report every
    3 h, transit loggers hourly); a breach reading is assumed to have lasted its whole interval
    (conservative, as GDP guidance expects when the logger cannot prove otherwise).
  * Suspect readings (ReadingQuality = 'Suspect') are stored and counted but never open or extend an
    excursion (sensor fault, not product exposure). Out-of-order readings (older than the logger's last
    processed reading) update the hourly exposure but do not change episode state.
  * severity: Critical = > 2 C (or > 10 %RH) beyond the limit, or an episode of >= 6 h;
    Major = > 1 C (or > 5 %RH) beyond, or >= 2 h; Minor = everything else.
  * MKT uses dH/R = 10,000 K (dH = 83.144 kJ/mol, the ICH Q1A default).
"""
from __future__ import annotations

import io
import logging
import time
from pathlib import Path

import numpy as np
import pandas as pd

from pipeline import config
from pipeline.db import pg, pg_fetch

log = logging.getLogger(__name__)
DDL = Path(__file__).resolve().parents[2] / "sql" / "06_trc_live_postgres.sql"
DH_R = 10000.0
MAX_INTERVAL_MIN = 180.0
DEFAULT_INTERVAL = {"WarehouseZone": 180.0, "Shipment": 60.0}


# --------------------------------------------------------------------------- setup
def ensure_schema() -> None:
    with pg() as c, c.cursor() as cur:
        cur.execute(DDL.read_text())


def backlog() -> dict:
    r = pg_fetch("""SELECT w.last_stg_id, (SELECT coalesce(max(_stg_id), 0) FROM staging.stg_iot),
                           (SELECT count(*) FROM staging.stg_iot s WHERE s._stg_id > w.last_stg_id)
                    FROM trc_live.watermark w WHERE w.stream = 'stg_iot'""")[0]
    return {"watermark": int(r[0]), "max_stg_id": int(r[1]), "backlog_rows": int(r[2])}


# --------------------------------------------------------------------------- 1. dynamic ranges
LIMITS_SQL = """
WITH cur_med AS (            -- current master version of every SKU (limits are product attributes)
    SELECT DISTINCT ON (medicineid) medicineid, storagemintempc tmin, storagemaxtempc tmax, maxhumiditypct hmax,
           coldchainflag cold
    FROM staging.stg_master ORDER BY medicineid, effectivefromdate DESC),
dev AS (                     -- every logger + where it is, from its latest reading
    SELECT DISTINCT ON (deviceid) deviceid, assettype, warehouseid, storagezoneid, shipmentid,
           storagemintempc ptmin, storagemaxtempc ptmax, maxhumiditypct phmax
    FROM staging.stg_iot {dev_filter} ORDER BY deviceid, _stg_id DESC),
zone_med AS (SELECT DISTINCT storagezoneid, medicineid FROM staging.stg_warehouse),
ship_med AS (SELECT DISTINCT shipmentid, medicineid FROM staging.stg_delivery),
goods AS (
    SELECT d.deviceid, m.medicineid, m.tmin, m.tmax, m.hmax, m.cold
    FROM dev d JOIN zone_med z ON d.assettype = 'WarehouseZone' AND z.storagezoneid = d.storagezoneid
    JOIN cur_med m ON m.medicineid = z.medicineid
    UNION ALL
    SELECT d.deviceid, m.medicineid, m.tmin, m.tmax, m.hmax, m.cold
    FROM dev d JOIN ship_med s ON d.assettype = 'Shipment' AND s.shipmentid = d.shipmentid
    JOIN cur_med m ON m.medicineid = s.medicineid),
-- strictest range; a mixed cold/ambient load cannot satisfy both bands -> the cold-chain SKUs are binding
scope AS (
    SELECT g.* FROM goods g
    WHERE g.cold = 'Y' OR NOT EXISTS (SELECT 1 FROM goods x WHERE x.deviceid = g.deviceid AND x.cold = 'Y')),
strict AS (
    SELECT deviceid, max(tmin) tmin, min(tmax) tmax, min(hmax) hmax, count(DISTINCT medicineid) meds,
           (array_agg(medicineid ORDER BY tmax - tmin, medicineid))[1] binding
    FROM scope GROUP BY deviceid)
INSERT INTO trc_live.limits (device_id, asset_type, warehouse_id, storage_zone_id, shipment_id, binding_medicine_id,
                             medicines, temp_min_c, temp_max_c, max_humidity_pct, limit_source, refreshed_at)
SELECT d.deviceid, d.assettype, d.warehouseid, d.storagezoneid, d.shipmentid, s.binding, coalesce(s.meds, 0),
       coalesce(s.tmin, d.ptmin), coalesce(s.tmax, d.ptmax), coalesce(s.hmax, d.phmax),
       CASE WHEN s.deviceid IS NULL THEN 'Device payload (fallback)'
            WHEN d.assettype = 'Shipment' THEN 'Medicine master (strictest shipment line)'
            ELSE 'Medicine master (strictest stocked SKU)' END, now()
FROM dev d LEFT JOIN strict s USING (deviceid)
ON CONFLICT (device_id) DO UPDATE SET asset_type = EXCLUDED.asset_type, warehouse_id = EXCLUDED.warehouse_id,
    storage_zone_id = EXCLUDED.storage_zone_id, shipment_id = EXCLUDED.shipment_id,
    binding_medicine_id = EXCLUDED.binding_medicine_id, medicines = EXCLUDED.medicines,
    temp_min_c = EXCLUDED.temp_min_c, temp_max_c = EXCLUDED.temp_max_c, max_humidity_pct = EXCLUDED.max_humidity_pct,
    limit_source = EXCLUDED.limit_source, refreshed_at = EXCLUDED.refreshed_at
"""


def refresh_limits(full: bool | None = None) -> dict:
    """Recompute the validation range of every logger when the goods may have changed (new warehouse or
    delivery rows staged since the last refresh); otherwise only loggers that have no range yet."""
    t0 = time.time()
    marks = pg_fetch("""SELECT (SELECT coalesce(max(_stg_id), 0) FROM staging.stg_warehouse),
                               (SELECT coalesce(max(_stg_id), 0) FROM staging.stg_delivery),
                               (SELECT coalesce(max(_stg_id), 0) FROM staging.stg_master),
                               (SELECT last_stg_id FROM trc_live.watermark WHERE stream = 'limits_goods')""")[0]
    goods_mark = int(marks[0]) * 1_000_000_000 + int(marks[1]) * 1000 + int(marks[2]) % 1000
    if full is None:
        full = marks[3] is None or int(marks[3]) != goods_mark
    dev_filter = "" if full else "WHERE deviceid NOT IN (SELECT device_id FROM trc_live.limits)"
    with pg() as c, c.cursor() as cur:
        cur.execute(LIMITS_SQL.format(dev_filter=dev_filter))
        n = cur.rowcount
        if full:
            cur.execute("""INSERT INTO trc_live.watermark (stream, last_stg_id) VALUES ('limits_goods', %s)
                           ON CONFLICT (stream) DO UPDATE SET last_stg_id = EXCLUDED.last_stg_id, updated_at = now()""",
                        (goods_mark,))
    src = dict(pg_fetch("SELECT limit_source, count(*) FROM trc_live.limits GROUP BY 1"))
    return {"mode": "full" if full else "new loggers only", "devices_upserted": n, "by_source": src,
            "seconds": round(time.time() - t0, 2)}


# --------------------------------------------------------------------------- 2-4. one micro-batch
PULL_SQL = """
SELECT s._stg_id AS stg_id, s.sensorreadingid, s.deviceid, s.assettype, s.warehouseid, s.storagezoneid, s.shipmentid,
       s.eventtimestamputc AS event_ts, s.ingestiontimestamputc AS ingest_ts, s._validated_at AS staged_at,
       s.temperaturec, s.relativehumiditypct, s.dooropenflag, s.shockg, s.batterylevelpct, s.readingquality,
       s.latearrivalflag, s.temperaturebreachflag, s.humiditybreachflag, s._batch_label,
       coalesce(l.temp_min_c, s.storagemintempc) tmin, coalesce(l.temp_max_c, s.storagemaxtempc) tmax,
       coalesce(l.max_humidity_pct, s.maxhumiditypct) hmax,
       coalesce(l.limit_source, 'Device payload (fallback)') limit_source
FROM staging.stg_iot s LEFT JOIN trc_live.limits l ON l.device_id = s.deviceid
WHERE s._stg_id > %s ORDER BY s._stg_id LIMIT %s
"""

RC_COLS = ["stg_id", "sensor_reading_id", "device_id", "asset_type", "warehouse_id", "storage_zone_id", "shipment_id",
           "event_ts", "ingest_ts", "processed_at", "temperature_c", "humidity_pct", "door_open", "shock_g",
           "battery_pct", "reading_quality", "late_arrival", "temp_min_c", "temp_max_c", "max_humidity_pct",
           "limit_source", "temp_dev_c", "interval_min", "dwh_temp_breach", "dwh_hum_breach", "src_temp_breach",
           "src_hum_breach", "validation", "out_of_order", "excursion_id", "batch_label", "microbatch_id"]
EX_COLS = ["excursion_id", "device_id", "asset_type", "warehouse_id", "storage_zone_id", "shipment_id",
           "excursion_type", "start_ts", "end_ts", "last_breach_ts", "status", "readings", "duration_min", "peak_dev",
           "peak_value", "limit_value", "severity", "detected_at", "detection_latency_s", "first_microbatch",
           "batch_label"]


def severity(kind: str, peak: float, minutes: float) -> str:
    hum = kind == "Humidity"
    if (not hum and peak > 2.0) or (hum and peak > 10.0) or minutes >= 360:
        return "Critical"
    if (not hum and peak > 1.0) or (hum and peak > 5.0) or minutes >= 120:
        return "Major"
    return "Minor"


def _copy(cur, table: str, df: pd.DataFrame, cols: list[str]) -> None:
    buf = io.StringIO()
    df[cols].to_csv(buf, index=False, header=False, na_rep="\\N", date_format="%Y-%m-%d %H:%M:%S%z")
    buf.seek(0)
    cur.copy_expert(f"COPY {table} ({', '.join(cols)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf)


def _episodes(df: pd.DataFrame, state: dict, open_ex: dict, new_id, mb_id: int, now) -> tuple[dict, int, int]:
    """Walk each logger's readings in event order and open / extend / close excursion episodes.
    df must be sorted by (device_id, event_ts). Returns touched episodes + opened / closed counts."""
    touched, opened, closed = {}, 0, 0
    ex_ids = np.full(len(df), np.nan)
    relevant = df.index[(df.dwh_temp_breach | df.dwh_hum_breach) & ~df.suspect & ~df.out_of_order]
    devs = set(df.loc[relevant, "device_id"]) | {d for d in df.device_id.unique() if state.get(d, {}).get("open")}
    sub = df[df.device_id.isin(devs) & ~df.suspect & ~df.out_of_order]
    for dev, g in sub.groupby("device_id", sort=False):
        oid = state.get(dev, {}).get("open")
        ex = open_ex.get(oid) if oid else None
        for i, r in g.iterrows():
            breach = r.dwh_temp_breach or r.dwh_hum_breach
            if breach:
                if r.dwh_temp_breach:
                    kind = "Temperature high" if r.temperature_c > r.temp_max_c else "Temperature low"
                    dev_v, val, lim = r.temp_dev_c, r.temperature_c, (r.temp_max_c if r.temperature_c > r.temp_max_c
                                                                       else r.temp_min_c)
                else:
                    kind, val, lim = "Humidity", r.humidity_pct, r.max_humidity_pct
                    dev_v = r.humidity_pct - r.max_humidity_pct
                if ex is None:
                    ex = {"excursion_id": new_id(), "device_id": dev, "asset_type": r.asset_type,
                          "warehouse_id": r.warehouse_id, "storage_zone_id": r.storage_zone_id,
                          "shipment_id": r.shipment_id, "excursion_type": kind, "start_ts": r.event_ts, "end_ts": None,
                          "last_breach_ts": r.event_ts, "status": "Open", "readings": 0, "duration_min": 0.0,
                          "peak_dev": 0.0, "peak_value": val, "limit_value": lim, "detected_at": now,
                          "detection_latency_s": max(0.0, (now - r.staged_at).total_seconds()),
                          "first_microbatch": mb_id, "batch_label": r._batch_label}
                    opened += 1
                ex["readings"] += 1
                ex["last_breach_ts"] = r.event_ts
                ex["duration_min"] = (r.event_ts - ex["start_ts"]).total_seconds() / 60 + r.interval_min
                if dev_v > ex["peak_dev"]:
                    ex["peak_dev"], ex["peak_value"], ex["limit_value"] = float(dev_v), float(val), float(lim)
                ex["severity"] = severity(ex["excursion_type"], ex["peak_dev"], ex["duration_min"])
                touched[ex["excursion_id"]] = ex
                ex_ids[df.index.get_loc(i)] = ex["excursion_id"]
            elif ex is not None:
                ex["end_ts"], ex["status"] = r.event_ts, "Closed"
                ex["duration_min"] = (r.event_ts - ex["start_ts"]).total_seconds() / 60
                ex["severity"] = severity(ex["excursion_type"], ex["peak_dev"], ex["duration_min"])
                touched[ex["excursion_id"]] = ex
                closed += 1
                ex = None
        state.setdefault(dev, {})["open"] = ex["excursion_id"] if ex is not None else None
    df["excursion_id"] = ex_ids
    return touched, opened, closed


def process_microbatch(dag_run_id: str | None = None, rows: int | None = None) -> dict | None:
    rows = rows or config.TRC_MICROBATCH_ROWS
    t0 = time.time()
    started = pd.Timestamp.now(tz="UTC")
    with pg() as c, c.cursor() as cur:
        cur.execute("SELECT last_stg_id FROM trc_live.watermark WHERE stream = 'stg_iot' FOR UPDATE")
        wm = int(cur.fetchone()[0])
        cur.execute(PULL_SQL, (wm, rows))
        df = pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])
        if df.empty:
            return None
        cur.execute("SELECT nextval(pg_get_serial_sequence('ops.trc_microbatch_log', 'microbatch_id'))")
        mb_id = int(cur.fetchone()[0])
        for col in ("event_ts", "ingest_ts", "staged_at"):
            df[col] = pd.to_datetime(df[col], utc=True)
        for col in ("temperaturec", "relativehumiditypct", "tmin", "tmax", "hmax", "shockg", "batterylevelpct"):
            df[col] = pd.to_numeric(df[col], errors="coerce").astype(float)
        df = df.rename(columns={"sensorreadingid": "sensor_reading_id", "deviceid": "device_id", "assettype": "asset_type",
                                "warehouseid": "warehouse_id", "storagezoneid": "storage_zone_id",
                                "shipmentid": "shipment_id", "temperaturec": "temperature_c",
                                "relativehumiditypct": "humidity_pct", "shockg": "shock_g", "batterylevelpct": "battery_pct",
                                "readingquality": "reading_quality", "tmin": "temp_min_c", "tmax": "temp_max_c",
                                "hmax": "max_humidity_pct"})
        # ---- per-logger state from earlier micro-batches
        devs = list(df.device_id.unique())
        cur.execute("SELECT device_id, last_event_ts, open_excursion_id, readings_seen FROM trc_live.device_state "
                    "WHERE device_id = ANY(%s)", (devs,))
        state = {d: {"last": pd.Timestamp(t) if t is not None else None, "open": o, "seen": n or 0}
                 for d, t, o, n in cur.fetchall()}
        open_ids = [s["open"] for s in state.values() if s["open"]]
        open_ex = {}
        if open_ids:
            cur.execute(f"SELECT {', '.join(EX_COLS)} FROM trc_live.excursion_event WHERE excursion_id = ANY(%s)",
                        (open_ids,))
            for row in cur.fetchall():
                e = dict(zip(EX_COLS, row))
                for k in ("start_ts", "last_breach_ts", "detected_at"):
                    e[k] = pd.Timestamp(e[k]) if e[k] is not None else None
                open_ex[e["excursion_id"]] = e
        # ---- range validation
        df = df.sort_values(["device_id", "event_ts", "stg_id"]).reset_index(drop=True)
        last = df.device_id.map(lambda d: state.get(d, {}).get("last"))
        last = pd.to_datetime(last, utc=True)
        df["out_of_order"] = last.notna() & (df.event_ts < last)
        prev = df.groupby("device_id").event_ts.shift(1)
        prev = prev.where(prev.notna(), last)
        gap = (df.event_ts - prev).dt.total_seconds() / 60
        default = df.asset_type.map(DEFAULT_INTERVAL).fillna(60.0)
        df["interval_min"] = np.where(gap.notna() & (gap > 0) & ~df.out_of_order,
                                      np.minimum(gap.fillna(0), MAX_INTERVAL_MIN), default)
        t, lo, hi = df.temperature_c, df.temp_min_c, df.temp_max_c
        df["temp_dev_c"] = np.maximum(np.maximum(lo - t, t - hi), 0).fillna(0).round(3)
        df["dwh_temp_breach"] = (t < lo) | (t > hi)
        df["dwh_hum_breach"] = df.humidity_pct > df.max_humidity_pct
        df["src_temp_breach"] = df.temperaturebreachflag.eq("Y")
        df["src_hum_breach"] = df.humiditybreachflag.eq("Y")
        df["suspect"] = df.reading_quality.eq("Suspect")
        dwh = df.dwh_temp_breach | df.dwh_hum_breach
        src = df.src_temp_breach | df.src_hum_breach
        df["validation"] = np.select([df.suspect, dwh & ~src, ~dwh & src], ["Suspect reading", "Missed by device",
                                                                            "Device false alarm"], "Agree")
        df["door_open"] = df.dooropenflag.eq("Y")
        df["late_arrival"] = df.latearrivalflag.eq("Y")
        now = pd.Timestamp.now(tz="UTC")
        df["processed_at"], df["microbatch_id"], df["batch_label"] = now, mb_id, df._batch_label

        # ---- episodes (stateful)
        def new_id():
            cur.execute("SELECT nextval(pg_get_serial_sequence('trc_live.excursion_event', 'excursion_id'))")
            return int(cur.fetchone()[0])
        touched, opened, closed = _episodes(df, state, open_ex, new_id, mb_id, now)
        df["excursion_id"] = df.excursion_id.astype("Int64")

        # ---- write: readings (idempotent on stg_id)
        cur.execute("CREATE TEMP TABLE _rc (LIKE trc_live.reading_check) ON COMMIT DROP")
        _copy(cur, "_rc", df, RC_COLS)
        cur.execute(f"INSERT INTO trc_live.reading_check SELECT * FROM _rc ON CONFLICT (stg_id) DO NOTHING")
        # ---- hourly exposure upsert (additive)
        df["hour_start"] = df.event_ts.dt.floor("h")
        df["valid"] = ~df.suspect
        df["tb"] = df.dwh_temp_breach & df.valid
        df["hb"] = df.dwh_hum_breach & df.valid
        df["exc_min"] = np.where(df.tb | df.hb, df.interval_min, 0.0)
        df["deg_min"] = np.where(df.valid, df.temp_dev_c * df.interval_min, 0.0)
        df["mkt"] = np.where(df.valid, np.exp(-DH_R / (df.temperature_c + 273.15)), 0.0)
        df["tv"] = df.temperature_c.where(df.valid)
        df["hv"] = df.humidity_pct.where(df.valid)
        h = df.groupby(["device_id", "hour_start"]).agg(
            asset_type=("asset_type", "first"), warehouse_id=("warehouse_id", "first"),
            storage_zone_id=("storage_zone_id", "first"), shipment_id=("shipment_id", "first"),
            readings=("stg_id", "size"), valid_readings=("valid", "sum"), temp_sum=("tv", "sum"),
            temp_min_c=("tv", "min"), temp_max_c=("tv", "max"), hum_sum=("hv", "sum"), hum_max_pct=("hv", "max"),
            temp_breach_readings=("tb", "sum"), hum_breach_readings=("hb", "sum"), excursion_minutes=("exc_min", "sum"),
            degree_minutes=("deg_min", "sum"), max_dev_c=("temp_dev_c", "max"), mkt_acc=("mkt", "sum"),
            door_open_readings=("door_open", "sum"), max_shock_g=("shock_g", "max"),
            limit_min_c=("temp_min_c", "max"), limit_max_c=("temp_max_c", "min")).reset_index()
        hcols = list(h.columns)
        cur.execute("CREATE TEMP TABLE _he (LIKE trc_live.hourly_exposure INCLUDING DEFAULTS) ON COMMIT DROP")
        _copy(cur, "_he", h, hcols)
        cur.execute("""
            INSERT INTO trc_live.hourly_exposure AS t SELECT * FROM _he
            ON CONFLICT (device_id, hour_start) DO UPDATE SET
              readings = t.readings + EXCLUDED.readings, valid_readings = t.valid_readings + EXCLUDED.valid_readings,
              temp_sum = t.temp_sum + EXCLUDED.temp_sum, temp_min_c = least(t.temp_min_c, EXCLUDED.temp_min_c),
              temp_max_c = greatest(t.temp_max_c, EXCLUDED.temp_max_c), hum_sum = t.hum_sum + EXCLUDED.hum_sum,
              hum_max_pct = greatest(t.hum_max_pct, EXCLUDED.hum_max_pct),
              temp_breach_readings = t.temp_breach_readings + EXCLUDED.temp_breach_readings,
              hum_breach_readings = t.hum_breach_readings + EXCLUDED.hum_breach_readings,
              excursion_minutes = t.excursion_minutes + EXCLUDED.excursion_minutes,
              degree_minutes = t.degree_minutes + EXCLUDED.degree_minutes,
              max_dev_c = greatest(t.max_dev_c, EXCLUDED.max_dev_c), mkt_acc = t.mkt_acc + EXCLUDED.mkt_acc,
              door_open_readings = t.door_open_readings + EXCLUDED.door_open_readings,
              max_shock_g = greatest(t.max_shock_g, EXCLUDED.max_shock_g), updated_at = now()""")
        # ---- excursion episodes upsert
        if touched:
            ex = pd.DataFrame(list(touched.values()))[EX_COLS]
            cur.execute("CREATE TEMP TABLE _ex (LIKE trc_live.excursion_event) ON COMMIT DROP")
            _copy(cur, "_ex", ex, EX_COLS)
            cur.execute(f"""INSERT INTO trc_live.excursion_event SELECT * FROM _ex
                            ON CONFLICT (excursion_id) DO UPDATE SET
                            {', '.join(f'{c} = EXCLUDED.{c}' for c in EX_COLS[1:] if c not in
                                       ('detected_at', 'detection_latency_s', 'first_microbatch', 'batch_label'))}""")
        # ---- logger state
        st = df[~df.out_of_order].groupby("device_id").agg(last_event_ts=("event_ts", "max"),
                                                            n=("stg_id", "size")).reset_index()
        lt = df[~df.out_of_order].sort_values("event_ts").groupby("device_id").temperature_c.last()
        st["last_temp_c"] = st.device_id.map(lt)
        st["open_excursion_id"] = st.device_id.map(lambda d: state.get(d, {}).get("open")).astype("Int64")
        st["readings_seen"] = st.device_id.map(lambda d: state.get(d, {}).get("seen", 0)) + st.n
        cur.execute("CREATE TEMP TABLE _ds (LIKE trc_live.device_state) ON COMMIT DROP")
        _copy(cur, "_ds", st, ["device_id", "last_event_ts", "last_temp_c", "open_excursion_id", "readings_seen"])
        cur.execute("""INSERT INTO trc_live.device_state AS t (device_id, last_event_ts, last_temp_c, open_excursion_id,
                              readings_seen, updated_at)
                       SELECT device_id, last_event_ts, last_temp_c, open_excursion_id, readings_seen, now() FROM _ds
                       ON CONFLICT (device_id) DO UPDATE SET last_event_ts = greatest(t.last_event_ts, EXCLUDED.last_event_ts),
                              last_temp_c = EXCLUDED.last_temp_c, open_excursion_id = EXCLUDED.open_excursion_id,
                              readings_seen = EXCLUDED.readings_seen, updated_at = now()""")
        # ---- watermark + metrics (same transaction)
        to_id = int(df.stg_id.max())
        cur.execute("UPDATE trc_live.watermark SET last_stg_id = %s, updated_at = now() WHERE stream = 'stg_iot'", (to_id,))
        cur.execute("SELECT count(*) FROM staging.stg_iot WHERE _stg_id > %s", (to_id,))
        left = int(cur.fetchone()[0])
        secs = time.time() - t0
        m = {"microbatch_id": mb_id, "dag_run_id": dag_run_id, "started_at": started, "finished_at": pd.Timestamp.now(tz="UTC"),
             "from_stg_id": wm + 1, "to_stg_id": to_id, "readings": len(df), "devices": len(devs),
             "batch_labels": ",".join(sorted(df._batch_label.dropna().unique())),
             "min_event_ts": df.event_ts.min(), "max_event_ts": df.event_ts.max(),
             "temp_breaches": int(df.tb.sum()), "hum_breaches": int(df.hb.sum()), "suspect_readings": int(df.suspect.sum()),
             "out_of_order": int(df.out_of_order.sum()), "missed_by_device": int((df.validation == "Missed by device").sum()),
             "device_false_alarms": int((df.validation == "Device false alarm").sum()),
             "excursions_opened": opened, "excursions_closed": closed, "hours_upserted": len(h),
             "processing_s": round(secs, 3), "rows_per_s": round(len(df) / max(secs, 1e-3), 1),
             "staging_lag_s": round((now - df.staged_at.max()).total_seconds(), 1), "backlog_rows": left}
        cols = list(m)
        cur.execute(f"INSERT INTO ops.trc_microbatch_log ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})",
                    [v.to_pydatetime() if isinstance(v, pd.Timestamp) else v for v in m.values()])
    log.info("micro-batch %s: %s readings, %s breaches, %s opened / %s closed, backlog %s (%.1fs)", mb_id, len(df),
             m["temp_breaches"] + m["hum_breaches"], opened, closed, left, secs)
    return {k: (str(v) if isinstance(v, pd.Timestamp) else v) for k, v in m.items()}


def run_microbatches(dag_run_id: str | None = None, max_batches: int | None = None, drain: bool = False) -> list[dict]:
    """Process up to max_batches micro-batches (or everything when drain=True, used for backfills)."""
    out = []
    limit = 10**9 if drain else (max_batches or config.TRC_MAX_MICROBATCHES)
    while len(out) < limit:
        r = process_microbatch(dag_run_id)
        if r is None:
            break
        out.append(r)
        if r["backlog_rows"] == 0:
            break
    return out


def open_alerts() -> list[dict]:
    rows = pg_fetch("""SELECT excursion_id, device_id, coalesce(storage_zone_id, shipment_id), excursion_type, severity,
                              start_ts, round(peak_dev::numeric, 2), round(duration_min::numeric)
                       FROM trc_live.excursion_event WHERE status = 'Open' ORDER BY severity, start_ts""")
    return [dict(zip(["excursion_id", "device_id", "where", "type", "severity", "start", "peak_dev", "minutes"], r))
            for r in rows]
