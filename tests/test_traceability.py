"""Phase 3 (End-to-End Traceability & Cold-Chain) tests:  pytest -q tests/test_traceability.py
Pure-logic tests always run; mart / speed-layer tests skip automatically when the DuckDB trc mart is absent."""
from __future__ import annotations

import json
import re
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from pipeline import config
from pipeline.traceability import stream as s
from pipeline.traceability.catalog import CATALOG
from pipeline.traceability.publish import refresh_no_for

ROOT = Path(__file__).resolve().parents[1]


def _has_trc() -> bool:
    if not Path(config.DUCKDB_PATH).exists():
        return False
    try:
        with duckdb.connect(str(config.DUCKDB_PATH), read_only=True) as c:
            return bool(c.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'trc'").fetchone()[0])
    except duckdb.IOException:        # locked by an Airflow writer
        return False


needs_trc = pytest.mark.skipif(not _has_trc(), reason="traceability mart not built / locked")


# ---------------------------------------------------------------- pure logic
def test_phase3_refresh_numbering():
    assert [refresh_no_for(x) for x in ("base", "refresh_02_2026Q2", "refresh_04_2026Q4",
                                        "refresh_05_2027Q1", "refresh_06_2027Q2")] == [0, 0, 0, 1, 2]


def test_phase3_refreshes_are_the_next_two_quarters():
    assert config.REFRESHES[5]["start"] == "2027-01-01" and config.REFRESHES[6]["end"] == "2027-06-30"
    assert config.PHASE3_FIRST_REFRESH == 5


@pytest.mark.parametrize("kind,peak,minutes,expected", [
    ("Temperature high", 2.5, 60, "Critical"),     # > 2 C beyond the band
    ("Temperature low", 0.4, 360, "Critical"),     # 6 h
    ("Temperature high", 1.2, 60, "Major"),        # > 1 C
    ("Temperature high", 0.5, 180, "Major"),       # >= 2 h (one 3-hourly zone reading)
    ("Temperature high", 0.5, 60, "Minor"),
    ("Humidity", 6.0, 60, "Major"),
    ("Humidity", 11.0, 60, "Critical"),
])
def test_severity_rules(kind, peak, minutes, expected):
    assert s.severity(kind, peak, minutes) == expected


def _readings(temps, start="2027-03-01T00:00:00Z", step_h=1, device="IOT-TRN-9", tmin=2.0, tmax=8.0):
    ts = pd.date_range(pd.Timestamp(start), periods=len(temps), freq=f"{step_h}h")
    df = pd.DataFrame({"device_id": device, "asset_type": "Shipment", "warehouse_id": None, "storage_zone_id": None,
                       "shipment_id": "SHP-1", "event_ts": ts, "staged_at": ts, "temperature_c": temps,
                       "humidity_pct": 50.0, "temp_min_c": tmin, "temp_max_c": tmax, "max_humidity_pct": 75.0,
                       "_batch_label": "t"})
    df["temp_dev_c"] = (df.temperature_c - tmax).clip(lower=0) + (tmin - df.temperature_c).clip(lower=0)
    df["dwh_temp_breach"] = (df.temperature_c > tmax) | (df.temperature_c < tmin)
    df["dwh_hum_breach"] = False
    df["suspect"] = False
    df["out_of_order"] = False
    df["interval_min"] = 60.0 * step_h
    return df


def _ids():
    n = {"i": 0}

    def nxt():
        n["i"] += 1
        return n["i"]
    return nxt


def test_episode_opens_extends_and_closes():
    df = _readings([5, 9, 10.5, 11, 6, 5])
    state, nid = {}, _ids()
    touched, opened, closed = s._episodes(df, state, {}, nid, 1, pd.Timestamp("2027-03-02", tz="UTC"))
    assert (opened, closed) == (1, 1)
    ex = next(iter(touched.values()))
    assert ex["readings"] == 3 and ex["status"] == "Closed" and ex["excursion_type"] == "Temperature high"
    assert ex["duration_min"] == 180 and ex["peak_dev"] == pytest.approx(3.0) and ex["severity"] == "Critical"
    assert state["IOT-TRN-9"]["open"] is None
    assert df.excursion_id.notna().sum() == 3


def test_episode_spans_two_microbatches():
    """Stateful processing: an excursion still open at the end of micro-batch 1 is extended (not duplicated) by 2."""
    state, nid, now = {}, _ids(), pd.Timestamp("2027-03-02", tz="UTC")
    b1 = _readings([5, 9, 9.5])
    t1, o1, c1 = s._episodes(b1, state, {}, nid, 1, now)
    assert (o1, c1) == (1, 0) and state["IOT-TRN-9"]["open"] == 1
    open_ex = {1: t1[1]}
    b2 = _readings([10, 7], start="2027-03-01T03:00:00Z")
    t2, o2, c2 = s._episodes(b2, state, open_ex, nid, 2, now)
    assert (o2, c2) == (0, 1)
    ex = t2[1]
    assert ex["readings"] == 3 and ex["status"] == "Closed" and ex["first_microbatch"] == 1
    assert ex["duration_min"] == 180        # first breach 01:00 -> first in-range reading 04:00
    assert state["IOT-TRN-9"]["open"] is None


def test_suspect_and_out_of_order_readings_never_open_episodes():
    df = _readings([5, 12, 12, 5])
    df.loc[1, "suspect"] = True
    df.loc[2, "out_of_order"] = True
    touched, opened, _ = s._episodes(df, {}, {}, _ids(), 1, pd.Timestamp("2027-03-02", tz="UTC"))
    assert opened == 0 and not touched


def test_catalog_contract():
    names = [q["name"] for q in CATALOG]
    assert len(names) == len(set(names)) and all(re.match(r"^T[ABC]\d_", n) for n in names)
    assert all(q.get("baseline") for q in CATALOG)
    assert {q["dashboard"].split(" ")[1] for q in CATALOG} == {"A", "B", "C"}


def test_trc_dashboards_reference_only_serving_and_speed_layers():
    for f in (ROOT / "grafana" / "trc_dashboards").glob("*.json"):
        d = json.loads(f.read_text())
        for p in d["panels"]:
            if p["type"] == "row":
                continue
            sql = p["targets"][0]["rawSql"]
            schemas = set(re.findall(r"\b(bi_trc|trc_live|ops|staging|ods|bi|bi_inv)\.", sql))
            assert schemas <= {"bi_trc", "trc_live", "ops"}, (d["uid"], p["title"], schemas)


# ---------------------------------------------------------------- built mart (skip if absent)
@needs_trc
def test_mart_grain_and_keys():
    with duckdb.connect(str(config.DUCKDB_PATH), read_only=True) as c:
        dup = c.execute("""SELECT count(*) FROM (SELECT stg_id FROM trc.fact_sensor_reading GROUP BY 1
                           HAVING count(*) > 1)""").fetchone()[0]
        assert dup == 0
        hourly = c.execute("""SELECT count(*) FROM (SELECT device_sk, hour_start FROM trc.fact_thermal_exposure_hourly
                              GROUP BY ALL HAVING count(*) > 1)""").fetchone()[0]
        assert hourly == 0
        assert c.execute("SELECT count(*) FROM trc.fact_sensor_reading WHERE device_sk = -1").fetchone()[0] == 0
        r, h = c.execute("""SELECT (SELECT count(*) FROM trc.fact_sensor_reading),
                                   (SELECT sum(readings) FROM trc.fact_thermal_exposure_hourly)""").fetchone()
        assert r == h


@needs_trc
def test_every_excursion_reading_belongs_to_an_episode():
    with duckdb.connect(str(config.DUCKDB_PATH), read_only=True) as c:
        orphan = c.execute("""SELECT count(*) FROM trc.fact_sensor_reading r
                              JOIN trc.dim_reading_profile p USING (reading_profile_sk)
                              WHERE (r.temp_breach OR r.humidity_breach) AND p.reading_quality = 'Valid'
                              AND NOT p.out_of_order AND r.excursion_id IS NULL""").fetchone()[0]
        assert orphan == 0


@needs_trc
def test_injected_scenarios_are_all_detected():
    """Ground truth written by the generator (IoT v2) must be found by the stream processor (recall = 100%)."""
    with duckdb.connect(str(config.DUCKDB_PATH), read_only=True) as c:
        c.execute("SET TimeZone = 'UTC'")
        ex = c.execute("""SELECT d.device_id, e.start_ts FROM trc.fact_excursion_event e JOIN trc.dim_device d USING (device_sk)
                       """).df()
    ex["start_ts"] = pd.to_datetime(ex.start_ts, utc=True)
    for rid in (5, 6):
        p = config.OVERSAMPLED_DIR / config.REFRESHES[rid]["label"] / "generation_stats.json"
        if not p.exists():
            pytest.skip("Phase 3 refreshes not generated")
        loaded = set(ex.device_id)
        for sc in json.loads(p.read_text()).get("iot_scenarios", []):
            if sc["device_id"] not in loaded:
                pytest.skip("refresh generated but not loaded")
            t = pd.Timestamp(sc["start"])
            hit = ex[(ex.device_id == sc["device_id"]) & ((ex.start_ts - t).abs() <= pd.Timedelta(hours=3))]
            assert len(hit), sc
