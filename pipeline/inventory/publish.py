"""
Phase 2 BI serving layer: DuckDB `inv` mart -> Postgres `bi_inv` schema (read by the Grafana IER dashboards).

  publish()    snapshot tables replaced in ONE transaction + one row in bi_inv.refresh_log + KPIs frozen in
               bi_inv.kpi_history (a dashboard sees the previous refresh or the new one, never half of each)
  reconcile()  bi_inv totals must equal the mart totals, otherwise the Airflow task fails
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
DDL = Path(__file__).resolve().parents[2] / "sql" / "05_bi_inventory_postgres.sql"

STOCK_SQL = """
    SELECT a.snapshot_date, a.warehouse_id, w.warehouse_name, w.census_region, a.medicine_id, m.generic_name,
           m.therapeutic_class, m.disease_category, coalesce(m.cold_chain_flag, 'U') AS cold_chain_flag,
           a.lots, a.closing_packs, a.available_packs, a.quarantine_packs, a.received_packs, a.shipped_packs,
           a.damaged_packs, a.expired_packs, a.exp_30_packs, a.exp_60_packs, a.exp_90_packs, a.stock_value_usd,
           a.exp_30_value_usd, a.exp_60_value_usd, a.exp_90_value_usd, a.avg_daily_outbound, a.days_of_cover,
           a.safety_stock_packs, a.reorder_point_packs, a.max_stock_packs, a.stock_status, a.pick_lots,
           a.fefo_flag_violations, a.fefo_strict_violations
    FROM inv.agg_stock_daily a
    JOIN inv.dim_warehouse w ON w.warehouse_id = a.warehouse_id
    JOIN mart.dim_medicine m ON m.medicine_id = a.medicine_id AND m.is_current
    WHERE a.stock_status <> 'Inactive'
    ORDER BY a.snapshot_date"""

EXPIRY_SQL = """
    SELECT d.full_date AS as_of, f.warehouse_lot_id, w.warehouse_id, w.warehouse_name, z.zone_type, m.medicine_id,
           m.generic_name, m.therapeutic_class, coalesce(m.cold_chain_flag, 'U') AS cold_chain_flag,
           b.production_batch_id, coalesce(pl.plant_name, 'Unknown') AS plant_name, e.full_date AS expiry_date,
           f.days_to_expiry, bd.band_label, bd.band_sk AS band_sort, bd.risk_level, f.closing_packs, f.available_packs,
           f.stock_value_usd, f.days_to_expiry < coalesce(m.min_remaining_shelf_life_days, 0) AS below_min_shelf_life
    FROM inv.fact_inventory_snapshot f
    JOIN mart.dim_date d ON d.date_key = f.snapshot_date_key
    JOIN mart.dim_date e ON e.date_key = f.expiry_date_key
    JOIN inv.dim_warehouse w USING (warehouse_sk)
    JOIN inv.dim_storage_zone z USING (zone_sk)
    JOIN mart.dim_medicine m USING (medicine_sk)
    JOIN inv.dim_batch b USING (batch_sk)
    JOIN inv.dim_shelf_life_band bd USING (band_sk)
    LEFT JOIN inv.dim_plant pl ON pl.plant_id = b.plant_id
    WHERE f.snapshot_date_key = (SELECT max(snapshot_date_key) FROM inv.fact_inventory_snapshot) AND f.closing_packs > 0"""

FEFO_SQL = """
    SELECT a.month_start, a.warehouse_id, w.warehouse_name, a.pick_lot_days, a.picked_packs, a.flag_compliant_lot_days,
           a.strict_violation_lot_days, a.fefo_wms_score_pct, a.fefo_strict_score_pct
    FROM inv.agg_fefo_monthly a JOIN inv.dim_warehouse w ON w.warehouse_id = a.warehouse_id ORDER BY 1, 2"""

INBOUND_SQL = """
    SELECT date_trunc('month', d.full_date)::DATE AS month_start, w.warehouse_id, w.warehouse_name, c.carrier_name,
           c.transport_mode, count(*) lines, sum(f.shipped_packs)::BIGINT shipped_packs,
           sum(f.received_packs)::BIGINT received_packs, sum(f.damaged_packs)::BIGINT damaged_packs, avg(f.lead_time_days) avg_lead_time_days,
           100.0 * avg(CASE WHEN f.otif_flag = 'Y' THEN 1 ELSE 0 END) otif_pct
    FROM inv.fact_inbound_shipment f
    JOIN mart.dim_date d ON d.date_key = f.delivery_date_key
    JOIN inv.dim_warehouse w USING (warehouse_sk)
    JOIN inv.dim_carrier c USING (carrier_sk)
    GROUP BY ALL ORDER BY 1"""


def refresh_no_for(label: str) -> int:
    """Phase-2 numbering: everything up to refresh_02 is the Phase-2 base load (0); refresh_03 -> 1, refresh_04 -> 2."""
    m = re.match(r"refresh_(\d+)", label or "")
    rid = int(m.group(1)) if m else 0
    return max(0, rid - (config.PHASE2_FIRST_REFRESH - 1))


def ensure_schema() -> None:
    with pg() as c, c.cursor() as cur:
        cur.execute(DDL.read_text())


def _copy(cur, table: str, df: pd.DataFrame) -> None:
    # pandas turns nullable integer sums into float64 ("11043.0"), which Postgres rejects for bigint columns
    for c in df.select_dtypes("float").columns:
        v = df[c].dropna()
        if c.endswith(("_packs", "_days", "lots", "_rows")) and len(v) and (v == v.round()).all():
            df[c] = df[c].astype("Int64")
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, na_rep="\\N")
    buf.seek(0)
    cur.copy_expert(f"COPY {table} ({', '.join(df.columns)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf)


def _kpis(con, through, window_from) -> list[tuple[str, str, float | None]]:
    """Headline KPIs as of the latest snapshot day ('All' + one row per warehouse)."""
    rows = con.execute("""
        SELECT coalesce(warehouse_id, 'All') seg, sum(closing_packs) stock_on_hand_packs, sum(stock_value_usd) stock_value_usd,
               count(*) FILTER (WHERE stock_status = 'Stockout') stockout_pairs,
               count(*) FILTER (WHERE stock_status = 'Below safety') below_safety_pairs,
               count(*) FILTER (WHERE stock_status = 'Reorder') reorder_pairs,
               count(*) FILTER (WHERE stock_status = 'Overstock') overstock_pairs,
               count(*) FILTER (WHERE stock_status = 'Healthy') healthy_pairs,
               sum(exp_30_packs + exp_60_packs + exp_90_packs) packs_expiring_90d,
               sum(exp_30_value_usd + exp_60_value_usd + exp_90_value_usd) at_risk_value_90d,
               median(days_of_cover) median_days_of_cover
        FROM inv.agg_stock_daily WHERE snapshot_date = ? AND stock_status <> 'Inactive'
        GROUP BY ROLLUP (warehouse_id)""", [through]).df()
    fefo = con.execute("""
        SELECT coalesce(warehouse_id, 'All') seg,
               100.0 * sum(flag_compliant_lot_days) / sum(pick_lot_days) fefo_wms_pct_latest_quarter,
               100.0 - 100.0 * sum(strict_violation_lot_days) / sum(pick_lot_days) fefo_strict_pct_latest_quarter
        FROM inv.agg_fefo_monthly WHERE month_start >= ? GROUP BY ROLLUP (warehouse_id)""", [window_from]).df()
    flows = con.execute("""
        SELECT 'All' seg, sum(expired_packs) expired_packs_latest_quarter, sum(shipped_packs) shipped_packs_latest_quarter
        FROM inv.agg_stock_daily WHERE snapshot_date >= ?""", [window_from]).df()
    out = []
    for df in (rows, fefo, flows):
        for _, r in df.iterrows():
            for k in df.columns:
                if k != "seg":
                    out.append((k, r["seg"], None if pd.isna(r[k]) else float(r[k])))
    return out


def _read_mart() -> dict:
    with duck(read_only=True) as con:
        # newest label of the most recent load ('base' < 'refresh_03_...' < 'refresh_04_...' sort correctly)
        latest = con.execute("""SELECT max(batch_label) FROM inv.fact_inventory_snapshot
                                WHERE loaded_at = (SELECT max(loaded_at) FROM inv.fact_inventory_snapshot)""").fetchone()[0] or "base"
        data_from, through = con.execute("""
            SELECT min(d.full_date) FILTER (WHERE f.batch_label = ?), max(d.full_date)
            FROM inv.fact_inventory_snapshot f JOIN mart.dim_date d ON d.date_key = f.snapshot_date_key""", [latest]).fetchone()
        window_from = (pd.Timestamp(through) - pd.DateOffset(months=2)).to_period("M").to_timestamp().date()
        return {
            "latest": latest, "data_from": data_from, "data_through": through, "window_from": window_from,
            "labels": ",".join(r[0] for r in con.execute(
                "SELECT DISTINCT batch_label FROM inv.fact_inventory_snapshot ORDER BY 1").fetchall()),
            "stock": con.execute(STOCK_SQL).df(), "expiry": con.execute(EXPIRY_SQL).df(),
            "fefo": con.execute(FEFO_SQL).df(), "inbound": con.execute(INBOUND_SQL).df(),
            "kpis": _kpis(con, through, window_from),
            "counts": con.execute("""SELECT (SELECT count(*) FROM inv.fact_inventory_snapshot),
                                            (SELECT count(*) FROM inv.fact_inbound_shipment),
                                            (SELECT count(*) FROM inv.fact_production_batch)""").fetchone(),
        }


def publish(dag_run_id: str | None = None) -> dict:
    t0 = time.perf_counter()
    ensure_schema()
    m = _read_mart()
    rno = refresh_no_for(m["latest"])
    with pg() as c, c.cursor() as cur:                       # ONE transaction: all-or-nothing
        for t, key in (("bi_inv.stock_daily", "stock"), ("bi_inv.expiry_lots", "expiry"),
                       ("bi_inv.fefo_monthly", "fefo"), ("bi_inv.inbound_monthly", "inbound")):
            cur.execute(f"TRUNCATE {t}")
            _copy(cur, t, m[key])
        cur.execute("DELETE FROM bi_inv.kpi_history WHERE refresh_no = %s", (rno,))
        cur.executemany("""INSERT INTO bi_inv.kpi_history (refresh_no, latest_label, published_at, kpi, segment, value)
                           VALUES (%s, %s, now(), %s, %s, %s)""", [(rno, m["latest"], *k) for k in m["kpis"]])
        snap, ship, prod = m["counts"]
        cur.execute("""
            INSERT INTO bi_inv.refresh_log (refresh_no, published_at, batch_labels, latest_label, data_from, data_through,
                   snapshot_rows, shipment_rows, production_rows, stock_daily_rows, publish_seconds, dag_run_id)
            VALUES (%s, now(), %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (refresh_no) DO UPDATE SET published_at = now(), batch_labels = EXCLUDED.batch_labels,
                   latest_label = EXCLUDED.latest_label, data_from = EXCLUDED.data_from,
                   data_through = EXCLUDED.data_through, snapshot_rows = EXCLUDED.snapshot_rows,
                   shipment_rows = EXCLUDED.shipment_rows, production_rows = EXCLUDED.production_rows,
                   stock_daily_rows = EXCLUDED.stock_daily_rows, publish_seconds = EXCLUDED.publish_seconds,
                   dag_run_id = EXCLUDED.dag_run_id""",
                    (rno, m["labels"], m["latest"], m["data_from"] if rno else None, m["data_through"], snap, ship, prod,
                     len(m["stock"]), time.perf_counter() - t0, dag_run_id))
    res = {"refresh_no": rno, "latest_label": m["latest"], "data_through": str(m["data_through"]),
           "stock_daily_rows": len(m["stock"]), "expiry_lots": len(m["expiry"]), "fefo_rows": len(m["fefo"]),
           "kpis": len(m["kpis"]), "publish_seconds": round(time.perf_counter() - t0, 2)}
    log.info("IER BI publish: %s", res)
    return res


def reconcile() -> dict:
    """Serving layer == mart: stock on the latest day, total packs shipped out, and FEFO pick counts."""
    with duck(read_only=True) as con:
        mart = con.execute("""
            SELECT (SELECT sum(closing_packs) FROM inv.fact_inventory_snapshot
                    WHERE snapshot_date_key = (SELECT max(snapshot_date_key) FROM inv.fact_inventory_snapshot)),
                   (SELECT sum(shipped_packs) FROM inv.fact_inventory_snapshot),
                   (SELECT count(*) FROM inv.fact_inventory_snapshot WHERE picked_packs > 0)""").fetchone()
    bi = pg_fetch("""SELECT (SELECT sum(closing_packs) FROM bi_inv.expiry_lots),
                            (SELECT sum(shipped_packs) FROM bi_inv.stock_daily),
                            (SELECT sum(pick_lot_days) FROM bi_inv.fefo_monthly)""")[0]
    res = {"mart_closing_latest": int(mart[0] or 0), "bi_closing_latest": int(bi[0] or 0),
           "mart_shipped_total": int(mart[1] or 0), "bi_shipped_total": int(bi[1] or 0),
           "mart_pick_lot_days": int(mart[2] or 0), "bi_pick_lot_days": int(bi[2] or 0)}
    if res["mart_closing_latest"] != res["bi_closing_latest"] or res["mart_shipped_total"] != res["bi_shipped_total"] \
            or res["mart_pick_lot_days"] != res["bi_pick_lot_days"]:
        raise ValueError(f"IER BI reconciliation failed: {res}")
    return res


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(publish())
    print(reconcile())
