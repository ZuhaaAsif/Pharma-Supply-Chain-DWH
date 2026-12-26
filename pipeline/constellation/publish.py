"""
Phase 4 BI serving layer: DuckDB `con` -> Postgres `bi_con` (read by the 360-degree Grafana dashboard).

  publish()    snapshot tables replaced in ONE transaction; the replenishment plan keeps every plan (one per
               refresh) so the dashboard can compare refresh over refresh; bi_con.refresh_log + kpi_history
  reconcile()  bi_con totals == con totals, else the Airflow task fails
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
DDL = Path(__file__).resolve().parents[2] / "sql" / "10_bi_constellation_postgres.sql"

POSITION_SQL = """
    SELECT p.week_start, p.warehouse_id, w.warehouse_name, p.medicine_id, m.generic_name, m.therapeutic_class,
           m.cold_chain_flag = 'Y' cold_chain, p.outbound_packs, p.demand_packs, p.net_sales_usd, p.gross_margin_usd,
           p.receipts_packs, p.inbound_lines, p.inbound_otif_lines, p.eow_available_packs, p.eow_stock_value_usd,
           p.eow_exp_30_value_usd, p.eow_exp_90_value_usd, p.expired_packs, p.damaged_packs, p.waste_value_usd,
           p.stockout_days, p.below_safety_days, p.overstock_days, p.excursions, p.excursion_minutes, p.packs_exposed,
           p.value_exposed_usd, p.rejected_inbound_packs, p.days_of_cover, p.availability_pct
    FROM con.fact_inventory_position_weekly p
    JOIN inv.dim_warehouse w ON w.warehouse_id = p.warehouse_id
    JOIN mart.dim_medicine m ON m.medicine_id = p.medicine_id AND m.is_current
    ORDER BY 1, 2, 4"""

PLAN_COLS = ["plan_label", "plan_date", "warehouse_id", "medicine_id", "generic_name", "therapeutic_class", "cold_chain",
             "abc_class", "service_level_pct", "demand_per_day", "demand_sd_per_day", "sales_trend_index",
             "hospital_trend_index", "demand_signal_index", "lead_time_days", "lead_time_sd_days", "review_days",
             "safety_stock_packs", "reorder_point_packs", "order_up_to_packs", "available_packs", "forecast_waste_packs",
             "forecast_waste_value_usd", "qa_hold_packs", "usable_packs", "in_transit_packs", "inventory_position_packs",
             "days_of_cover", "surplus_packs", "order_packs", "order_value_usd", "margin_at_risk_usd",
             "transfer_from_warehouse", "transfer_packs", "action", "priority", "reason"]


def plan_no_for(label: str) -> int:
    """Phase-4 numbering: everything up to refresh_06 is the base plan (0); refresh_07 -> 1, refresh_08 -> 2."""
    m = re.search(r"refresh_(\d+)", label or "")
    rid = int(m.group(1)) if m else 0
    return max(0, rid - (config.PHASE4_FIRST_REFRESH - 1))


def ensure_schema() -> None:
    with pg() as c, c.cursor() as cur:
        cur.execute(DDL.read_text())


def _copy(cur, table: str, df: pd.DataFrame) -> None:
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, na_rep="\\N")
    buf.seek(0)
    cur.copy_expert(f"COPY {table} ({','.join(df.columns)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf)


def publish(dag_run_id: str | None = None) -> dict:
    t0 = time.perf_counter()
    ensure_schema()
    with duck(read_only=True) as con:
        label, plan_date = con.execute("""SELECT plan_label, plan_date FROM con.etl_load_log l
                                          JOIN (SELECT DISTINCT plan_label, plan_date FROM con.fact_replenishment_plan) p
                                          USING (plan_label) ORDER BY l.loaded_at DESC LIMIT 1""").fetchone()
        pos = con.execute(POSITION_SQL).df()
        plan = con.execute(f"""SELECT p.{', p.'.join(PLAN_COLS)}, w.warehouse_name
                               FROM con.fact_replenishment_plan p JOIN inv.dim_warehouse w USING (warehouse_id)
                               WHERE p.plan_label = ?""", [label]).df()
        lots = con.execute("""SELECT f.plan_label, f.plan_date, f.warehouse_id, f.medicine_id, m.generic_name, f.warehouse_lot_id,
                                     f.expiry_date, f.days_to_expiry, f.available_packs, f.sellable_before_expiry,
                                     f.forecast_waste_packs, f.forecast_waste_value_usd
                              FROM con.fact_lot_expiry_forecast f
                              JOIN mart.dim_medicine m ON m.medicine_id = f.medicine_id AND m.is_current
                              WHERE f.plan_label = ?""", [label]).df()
        kpi = con.execute("SELECT * FROM con.agg_enterprise_kpi_monthly ORDER BY 1").df()
        hist = con.execute("SELECT kpi, value FROM con.kpi_refresh_history WHERE plan_label = ?", [label]).df()
    plan_no = plan_no_for(label)
    plan.insert(0, "plan_no", plan_no)
    with pg() as c, c.cursor() as cur:            # ONE transaction: the dashboard never sees half a refresh
        cur.execute("TRUNCATE bi_con.position_weekly, bi_con.lot_expiry_forecast, bi_con.kpi_monthly")
        cur.execute("DELETE FROM bi_con.replenishment_plan WHERE plan_no = %s", (plan_no,))
        _copy(cur, "bi_con.position_weekly", pos)
        _copy(cur, "bi_con.replenishment_plan", plan)
        _copy(cur, "bi_con.lot_expiry_forecast", lots)
        _copy(cur, "bi_con.kpi_monthly", kpi)
        cur.execute("DELETE FROM bi_con.kpi_history WHERE plan_no = %s", (plan_no,))
        cur.executemany("INSERT INTO bi_con.kpi_history VALUES (%s, %s, %s, %s, %s)",
                        [(plan_no, label, plan_date, r.kpi, None if pd.isna(r.value) else float(r.value))
                         for r in hist.itertuples()])
        cur.execute("""INSERT INTO bi_con.refresh_log (plan_no, plan_label, plan_date, position_rows, plan_rows,
                                                       publish_seconds, dag_run_id)
                       VALUES (%s, %s, %s, %s, %s, %s, %s)
                       ON CONFLICT (plan_no) DO UPDATE SET plan_label = EXCLUDED.plan_label, plan_date = EXCLUDED.plan_date,
                           published_at = now(), position_rows = EXCLUDED.position_rows, plan_rows = EXCLUDED.plan_rows,
                           publish_seconds = EXCLUDED.publish_seconds, dag_run_id = EXCLUDED.dag_run_id""",
                    (plan_no, label, plan_date, len(pos), len(plan), time.perf_counter() - t0, dag_run_id))
    out = {"plan_no": plan_no, "plan_label": label, "plan_date": str(plan_date), "position_rows": len(pos),
           "plan_rows": len(plan), "lot_rows": len(lots), "kpi_months": len(kpi),
           "publish_seconds": round(time.perf_counter() - t0, 2)}
    log.info("bi_con publish: %s", out)
    return out


def reconcile() -> dict:
    with duck(read_only=True) as con:
        mart = con.execute("""SELECT (SELECT sum(outbound_packs) FROM con.fact_inventory_position_weekly),
                                     (SELECT sum(net_sales_usd) FROM con.fact_inventory_position_weekly),
                                     (SELECT count(*) FROM con.agg_enterprise_kpi_monthly)""").fetchone()
        label = con.execute("SELECT plan_label FROM con.etl_load_log ORDER BY loaded_at DESC LIMIT 1").fetchone()[0]
        plan_n = con.execute("SELECT count(*) FROM con.fact_replenishment_plan WHERE plan_label = ?", [label]).fetchone()[0]
    bi = pg_fetch("""SELECT (SELECT sum(outbound_packs) FROM bi_con.position_weekly),
                            (SELECT sum(net_sales_usd) FROM bi_con.position_weekly),
                            (SELECT count(*) FROM bi_con.kpi_monthly),
                            (SELECT count(*) FROM bi_con.replenishment_plan WHERE plan_label = %s)""", (label,))[0]
    res = {"con_outbound": mart[0], "bi_outbound": bi[0], "con_net_sales": round(mart[1] or 0, 2),
           "bi_net_sales": round(bi[1] or 0, 2), "con_kpi_months": mart[2], "bi_kpi_months": bi[2],
           "con_plan_rows": plan_n, "bi_plan_rows": bi[3], "plan_label": label}
    if (mart[0] != bi[0] or abs((mart[1] or 0) - (bi[1] or 0)) > 0.01 or mart[2] != bi[2] or plan_n != bi[3]):
        raise ValueError(f"bi_con reconciliation failed: {res}")
    return res


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(publish())
    print(reconcile())
