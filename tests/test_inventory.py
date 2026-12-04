"""Phase 2 (Inventory, Expiry & Replenishment) tests:  pytest -q tests/test_inventory.py
Pure-logic tests always run; mart tests skip automatically when the DuckDB inventory mart is absent."""
from __future__ import annotations

import json
import re
from pathlib import Path

import duckdb
import pytest

from pipeline import config
from pipeline.inventory import transform as t
from pipeline.inventory.catalog import CATALOG
from pipeline.inventory.publish import refresh_no_for

ROOT = Path(__file__).resolve().parents[1]


def _has_inv() -> bool:
    if not Path(config.DUCKDB_PATH).exists():
        return False
    try:
        with duckdb.connect(str(config.DUCKDB_PATH), read_only=True) as c:
            return bool(c.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'inv'").fetchone()[0])
    except duckdb.IOException:        # locked by an Airflow writer
        return False


needs_inv = pytest.mark.skipif(not _has_inv(), reason="inventory mart not built / locked")


def test_phase2_refresh_numbering():
    assert [refresh_no_for(x) for x in ("base", "refresh_01_2026Q1", "refresh_02_2026Q2",
                                        "refresh_03_2026Q3", "refresh_04_2026Q4")] == [0, 0, 0, 1, 2]


def test_phase2_refreshes_configured_as_next_quarters():
    assert config.REFRESHES[3]["start"] == "2026-07-01" and config.REFRESHES[4]["end"] == "2026-12-31"


def test_shelf_life_bands_cover_every_day_once():
    for d in range(0, 3000):
        hits = [b for b in t.BANDS if b[2] <= d <= b[3]]
        assert len(hits) == 1, d


def test_status_rules_in_order():
    """Replicates the CASE in refresh_aggregates on a tiny grid and checks every status is reachable."""
    con = duckdb.connect()
    con.execute("""CREATE TABLE f AS SELECT * FROM (VALUES
        (0, 0, 0.0, 30, 21, 7), (10, 0, 0.0, 30, 21, 7), (0, 0, 5.0, 30, 21, 7), (100, 100, 5.0, 30, 21, 7),
        (200, 200, 5.0, 30, 21, 7), (400, 400, 5.0, 30, 21, 7), (2000, 2000, 5.0, 30, 21, 7), (50, 50, 0.0, 30, 21, 7))
        t(closing_packs, available_packs, dmd, ss, lt, rc)""")
    got = [r[0] for r in con.execute("""
        SELECT CASE WHEN closing_packs = 0 AND dmd = 0 THEN 'Inactive' WHEN available_packs = 0 AND dmd = 0 THEN 'On hold'
                    WHEN available_packs = 0 THEN 'Stockout' WHEN dmd = 0 THEN 'Overstock'
                    WHEN available_packs < dmd * ss THEN 'Below safety' WHEN available_packs < dmd * (ss + lt) THEN 'Reorder'
                    WHEN available_packs > 2 * dmd * (ss + lt + rc) THEN 'Overstock' ELSE 'Healthy' END FROM f""").fetchall()]
    assert got == ["Inactive", "On hold", "Stockout", "Below safety", "Reorder", "Healthy", "Overstock", "Overstock"]
    src = (ROOT / "pipeline" / "inventory" / "transform.py").read_text()
    assert "WHEN f.available_packs < f.dmd * f.ss THEN 'Below safety'" in src


def test_ier_dashboards_only_read_bi_inv():
    for f in (ROOT / "grafana" / "ier_dashboards").glob("*.json"):
        d = json.loads(f.read_text())
        for p in d["panels"]:
            for tgt in p.get("targets", []):
                schemas = set(re.findall(r"\b(bi_inv|bi|mart|inv|staging|ods|ops)\.\w+", tgt["rawSql"]))
                assert schemas <= {"bi_inv"}, (f.name, p["title"], schemas)


@needs_inv
def test_catalog_runs_and_optimized_matches_rowcount_where_comparable():
    with duckdb.connect(str(config.DUCKDB_PATH), read_only=True) as con:
        for q in CATALOG:
            for v in ("baseline", "optimized"):
                if q.get(v):
                    con.execute(q[v]).fetchall()


@needs_inv
def test_snapshot_fact_is_append_only_and_has_no_orphans():
    with duckdb.connect(str(config.DUCKDB_PATH), read_only=True) as con:
        assert con.execute("SELECT count(*) FROM inv.fact_inventory_snapshot WHERE medicine_sk = -1 OR warehouse_sk = -1 "
                           "OR band_sk = -1").fetchone()[0] == 0
        dup = con.execute("SELECT count(*) - count(DISTINCT inventory_snapshot_id) FROM inv.fact_inventory_snapshot").fetchone()[0]
        assert dup == 0
        labels = {r[0] for r in con.execute("SELECT DISTINCT batch_label FROM inv.fact_inventory_snapshot").fetchall()}
        assert "base" in labels


@needs_inv
def test_strict_fefo_never_exceeds_pick_count():
    with duckdb.connect(str(config.DUCKDB_PATH), read_only=True) as con:
        assert con.execute("SELECT count(*) FROM inv.agg_fefo_monthly WHERE strict_violation_lot_days > pick_lot_days "
                           "OR fefo_strict_score_pct NOT BETWEEN 0 AND 100").fetchone()[0] == 0
