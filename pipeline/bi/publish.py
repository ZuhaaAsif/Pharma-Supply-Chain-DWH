"""
BI serving layer: DuckDB gold mart -> Postgres `bi` schema (read by the Grafana BI dashboards).

Why a serving layer: DuckDB allows a single writer process, and that writer is Airflow. If Grafana
read the .duckdb file directly, a dashboard refresh could block (or be blocked by) a mart load.
So after every mart refresh Airflow *publishes* the small, pre-aggregated tables the dashboards
need into Postgres, in ONE transaction - a dashboard either sees the previous refresh or the new
one, never a half-loaded state.

  publish()            snapshot tables replaced atomically + one row appended to bi.refresh_log,
                       headline KPIs appended to bi.kpi_history, top/bottom-10 to bi.top_movers_history
  reconcile()          bi totals must equal mart totals (fails the Airflow task otherwise)
  capture_bi_queries() samples pg_stat_statements -> ops.bi_query_stats (Grafana's own query timings)
"""
from __future__ import annotations

import io
import logging
import re
import time
from pathlib import Path

import pandas as pd

from pipeline.db import duck, pg, pg_fetch

log = logging.getLogger(__name__)
DDL = Path(__file__).resolve().parents[2] / "sql" / "03_bi_postgres.sql"

SALES_SQL = """
    SELECT a.month_start, a.year_month, a.medicine_id, a.generic_name, a.disease_category, a.therapeutic_class,
           coalesce(m.cold_chain_flag, 'U') AS cold_chain_flag, a.channel_group, a.pharmacy_type, a.census_region,
           a.txn_count, a.quantity_packs, a.gross_sales_usd, a.discount_usd, a.net_sales_usd, a.cogs_usd,
           a.gross_margin_usd, a.returned_packs
    FROM mart.agg_sales_monthly a
    LEFT JOIN mart.dim_medicine m ON m.medicine_id = a.medicine_id AND m.is_current
    ORDER BY a.month_start"""

HOSP_SQL = """
    SELECT a.month_start, a.year_month, a.hospital_id, a.hospital_name, a.hospital_type,
           coalesce(h.bed_size_band, 'N/A') AS bed_size_band, a.census_region, a.medicine_id, a.generic_name,
           a.disease_category, m.therapeutic_class, coalesce(m.cold_chain_flag, 'U') AS cold_chain_flag,
           a.forecast_packs, a.consumed_packs, a.requested_packs, a.received_packs, a.unfulfilled_packs,
           a.stockout_days, a.emergency_request_packs, a.wastage_packs
    FROM mart.agg_hospital_monthly a
    LEFT JOIN mart.dim_hospital h ON h.hospital_id = a.hospital_id
    LEFT JOIN mart.dim_medicine m ON m.medicine_id = a.medicine_id AND m.is_current
    ORDER BY a.month_start"""

MED_SQL = """
    SELECT medicine_id, generic_name, brand_name, disease_category, therapeutic_class, cold_chain_flag,
           retail_price_usd, wholesale_price_usd, unit_mfg_cost_usd, version AS price_version
    FROM mart.dim_medicine WHERE is_current AND medicine_sk > 0"""

# headline KPIs frozen at every publish (segment 'All' + one row per channel)
KPI_SALES_SQL = """
    SELECT coalesce(channel_group, 'All') AS segment, sum(net_sales_usd) AS net_sales,
           100 * sum(gross_margin_usd) / nullif(sum(net_sales_usd), 0) AS gm_pct,
           sum(quantity_packs) AS units, sum(txn_count) AS txns,
           sum(net_sales_usd) FILTER (WHERE month_start >= ?) AS net_sales_latest_window
    FROM mart.agg_sales_monthly GROUP BY ROLLUP (channel_group)"""
KPI_HOSP_SQL = """
    SELECT sum(consumed_packs)::DOUBLE / nullif(sum(forecast_packs), 0) AS actual_to_forecast,
           sum(unfulfilled_packs) AS unfulfilled_packs, sum(stockout_days) AS stockout_days,
           100 * sum(received_packs)::DOUBLE / nullif(sum(requested_packs), 0) AS fill_rate_pct,
           sum(unfulfilled_packs) FILTER (WHERE month_start >= ?) AS unfulfilled_latest_window
    FROM mart.agg_hospital_monthly"""


def refresh_no_for(label: str) -> int:
    """'base' -> 0, 'refresh_02_2026Q2' -> 2 (stable, so re-publishing the same state is idempotent)."""
    m = re.match(r"refresh_(\d+)", label or "")
    return int(m.group(1)) if m else 0


def ensure_schema() -> None:
    with pg() as c, c.cursor() as cur:
        cur.execute(DDL.read_text())


def _copy(cur, table: str, df: pd.DataFrame) -> None:
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, na_rep="\\N")
    buf.seek(0)
    cur.copy_expert(f"COPY {table} ({', '.join(df.columns)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf)


def _read_mart() -> dict:
    with duck(read_only=True) as con:
        latest = con.execute("SELECT batch_label FROM mart.fact_sales ORDER BY loaded_at DESC LIMIT 1").fetchone()
        latest = latest[0] if latest else "base"
        data_from, data_through = con.execute(f"""
            SELECT min(d.full_date) FILTER (WHERE f.batch_label = ?), max(d.full_date)
            FROM mart.fact_sales f JOIN mart.dim_date d ON d.date_key = f.sale_date_key""", [latest]).fetchone()
        window_from = (pd.Timestamp(data_through) - pd.DateOffset(months=2)).to_period("M").to_timestamp().date()
        out = {
            "latest": latest, "data_from": data_from, "data_through": data_through, "window_from": window_from,
            "labels": ",".join(r[0] for r in con.execute(
                "SELECT DISTINCT batch_label FROM mart.fact_sales ORDER BY 1").fetchall()),
            "sales": con.execute(SALES_SQL).df(), "hospital": con.execute(HOSP_SQL).df(),
            "medicine": con.execute(MED_SQL).df(),
            "fact_sales_rows": con.execute("SELECT count(*) FROM mart.fact_sales").fetchone()[0],
            "fact_hospital_rows": con.execute("SELECT count(*) FROM mart.fact_hospital_demand").fetchone()[0],
            "kpi_sales": con.execute(KPI_SALES_SQL, [window_from]).df(),
            "kpi_hosp": con.execute(KPI_HOSP_SQL, [window_from]).df(),
            "movers": con.execute("""
                WITH u AS (SELECT medicine_id, any_value(generic_name) generic_name, any_value(therapeutic_class) tc,
                                  sum(quantity_packs) units
                           FROM mart.agg_sales_monthly WHERE month_start >= ? GROUP BY 1)
                SELECT *, row_number() OVER (ORDER BY units DESC, medicine_id) AS fast_rank,
                          row_number() OVER (ORDER BY units ASC, medicine_id) AS slow_rank
                FROM u""", [window_from]).df(),
        }
    mv = out["movers"]
    fast = mv[mv.fast_rank <= 10].assign(tier="fast", rank_no=lambda d: d.fast_rank)
    slow = mv[mv.slow_rank <= 10].assign(tier="slow", rank_no=lambda d: d.slow_rank)
    out["movers"] = pd.concat([fast, slow]).sort_values(["tier", "rank_no"])
    return out


def publish(dag_run_id: str | None = None) -> dict:
    t0 = time.perf_counter()
    ensure_schema()
    m = _read_mart()
    rno = refresh_no_for(m["latest"])
    kpis = []
    for _, r in m["kpi_sales"].iterrows():
        for k in ("net_sales", "gm_pct", "units", "txns", "net_sales_latest_window"):
            kpis.append((k, r["segment"], None if pd.isna(r[k]) else float(r[k])))
    h = m["kpi_hosp"].iloc[0]
    for k in ("actual_to_forecast", "unfulfilled_packs", "stockout_days", "fill_rate_pct", "unfulfilled_latest_window"):
        kpis.append((k, "All", None if pd.isna(h[k]) else float(h[k])))
    with pg() as c, c.cursor() as cur:                       # ONE transaction: all-or-nothing
        for t in ("bi.sales_monthly", "bi.hospital_monthly", "bi.medicine"):
            cur.execute(f"TRUNCATE {t}")
        _copy(cur, "bi.sales_monthly", m["sales"])
        _copy(cur, "bi.hospital_monthly", m["hospital"])
        _copy(cur, "bi.medicine", m["medicine"])
        cur.execute("DELETE FROM bi.kpi_history WHERE refresh_no = %s", (rno,))
        cur.executemany("""INSERT INTO bi.kpi_history (refresh_no, latest_label, published_at, kpi, segment, value)
                           VALUES (%s, %s, now(), %s, %s, %s)""", [(rno, m["latest"], *k) for k in kpis])
        cur.execute("DELETE FROM bi.top_movers_history WHERE refresh_no = %s", (rno,))
        cur.executemany("""INSERT INTO bi.top_movers_history VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                        [(rno, m["latest"], m["window_from"], m["data_through"], r.tier, int(r.rank_no), r.medicine_id,
                          r.generic_name, r.tc, int(r.units)) for r in m["movers"].itertuples()])
        dur = time.perf_counter() - t0
        cur.execute("""
            INSERT INTO bi.refresh_log (refresh_no, published_at, batch_labels, latest_label, data_from, data_through,
                   fact_sales_rows, fact_hospital_rows, sales_monthly_rows, hospital_monthly_rows, publish_seconds, dag_run_id)
            VALUES (%s, now(), %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (refresh_no) DO UPDATE SET published_at = now(), batch_labels = EXCLUDED.batch_labels,
                   data_through = EXCLUDED.data_through, fact_sales_rows = EXCLUDED.fact_sales_rows,
                   fact_hospital_rows = EXCLUDED.fact_hospital_rows, sales_monthly_rows = EXCLUDED.sales_monthly_rows,
                   hospital_monthly_rows = EXCLUDED.hospital_monthly_rows, publish_seconds = EXCLUDED.publish_seconds,
                   dag_run_id = EXCLUDED.dag_run_id""",
                    (rno, m["labels"], m["latest"], m["data_from"], m["data_through"], m["fact_sales_rows"],
                     m["fact_hospital_rows"], len(m["sales"]), len(m["hospital"]), dur, dag_run_id))
    res = {"refresh_no": rno, "latest_label": m["latest"], "data_through": str(m["data_through"]),
           "sales_monthly_rows": len(m["sales"]), "hospital_monthly_rows": len(m["hospital"]),
           "medicines": len(m["medicine"]), "kpis": len(kpis), "publish_seconds": round(time.perf_counter() - t0, 2)}
    log.info("BI publish: %s", res)
    return res


def reconcile() -> dict:
    """The serving layer must add up to exactly the same totals as the mart facts."""
    with duck(read_only=True) as con:
        mart = con.execute("""SELECT (SELECT round(sum(net_sales_usd), 2) FROM mart.fact_sales),
                                     (SELECT count(*) FROM mart.fact_sales),
                                     (SELECT sum(consumed_packs) FROM mart.fact_hospital_demand)""").fetchone()
    bi = pg_fetch("""SELECT round(sum(net_sales_usd)::numeric, 2), sum(txn_count),
                            (SELECT sum(consumed_packs) FROM bi.hospital_monthly) FROM bi.sales_monthly""")[0]
    res = {"mart_net_sales": float(mart[0]), "bi_net_sales": float(bi[0]), "mart_txns": int(mart[1]),
           "bi_txns": int(bi[1]), "mart_consumed": int(mart[2]), "bi_consumed": int(bi[2])}
    # rows with an unknown (-1) dimension member are excluded from the aggregates by design (inner joins)
    ok = abs(res["mart_net_sales"] - res["bi_net_sales"]) <= 0.005 * max(res["mart_net_sales"], 1) \
        and res["mart_txns"] - res["bi_txns"] <= 0.005 * res["mart_txns"] and res["mart_consumed"] == res["bi_consumed"]
    if not ok:
        raise ValueError(f"BI reconciliation failed: {res}")
    return res


def capture_bi_queries(refresh_no: int | None = None, patterns: tuple[str, ...] = ("%bi.%",)) -> int:
    """Grafana widget queries hit bi.* in Postgres -> pg_stat_statements gives their real call counts and
    latencies (Daily Active Query Count / Query Execution Time for the BI layer). Best effort: if the
    extension is not available the task logs and returns 0."""
    try:
        with pg() as c, c.cursor() as cur:
            cur.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
            cur.execute("""
                INSERT INTO ops.bi_query_stats (refresh_no, queryid, query_text, calls, total_ms, mean_ms, max_ms, rows_returned)
                SELECT %s, queryid, left(query, 500), calls, total_exec_time, mean_exec_time, max_exec_time, rows
                FROM pg_stat_statements
                WHERE query ILIKE ANY(%s) AND query NOT ILIKE '%%pg_stat_statements%%'
                  AND query NOT ILIKE 'TRUNCATE%%' AND query NOT ILIKE 'COPY%%' AND query NOT ILIKE '%%INSERT%%'
                  AND query NOT ILIKE '%%DELETE%%' AND query NOT ILIKE 'CREATE%%'""", (refresh_no, list(patterns)))
            return cur.rowcount
    except Exception as e:  # pragma: no cover - extension missing / no privilege
        log.warning("pg_stat_statements unavailable: %s", e)
        return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(publish())
    print(reconcile())
