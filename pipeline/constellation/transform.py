"""
Phase 4 (bonus) - Enterprise Fact Constellation: SDI + IER + TRC marts -> schema `con` (DuckDB).

Answers the inventory-management question per warehouse x medicine: what to ORDER, what to TRANSFER between
warehouses, what to MARK DOWN before it expires, what to HOLD for QA after a cold-chain excursion - and why.

Drill-across rule: each fact is aggregated to the common grain first (warehouse x medicine x week, or x month),
then the aggregates are joined on the conformed keys. Joining raw facts would fan out (lot-days x sales lines x
sensor readings) and double count every measure.

Replenishment model (fact_replenishment_plan, one plan per refresh, as of the last inventory snapshot date):
  d, sd_d        mean / std of daily OUTBOUND packs of the warehouse (IER) over the trailing 8 weeks, times the SDI
                 demand signal: downstream sales trend (last 8 weeks vs the same weeks a year earlier) and the hospital
                 demand-trend index, blended by the medicine's hospital share and clipped to 0.80-1.30.
                 (Retail sales are a ~6 % sample of consumption, so they steer the forecast but do not size it.)
  LT, sd_LT      production order->release (IER fact_production_batch, per medicine) + plant->warehouse transit
                 (IER fact_inbound_shipment, per warehouse x medicine, falling back to the warehouse)
  z              service level by ABC class of enterprise net sales: A 98 % (2.05), B 95 % (1.65), C 90 % (1.28)
  SS             z * sqrt(LT * sd_d^2 + d^2 * sd_LT^2)                       (demand AND lead-time uncertainty)
  ROP            d * LT + SS          order-up-to S = d * (LT + R) + SS, R = review cycle (master data)
  waste          FEFO sell-down of every lot on hand: a lot sells only until (days_to_expiry - minimum remaining
                 shelf life customers accept) and only after the earlier-expiring lots; the rest is forecast waste
                 (horizon 180 days)
  QA hold        packs exposed by TRC excursions in the warehouse in the last 14 days + reject-candidate inbound
  position       usable (available - waste - QA hold) + in transit
  action         QA hold > Expedite (position < SS) > Transfer in (another warehouse holds surplus) > Order now
                 (position <= ROP) > Markdown / transfer out (forecast waste) > Reduce (position > 2 S or no
                 demand) > OK
"""
from __future__ import annotations

import logging
import math
import time
from pathlib import Path

import pandas as pd

from pipeline.db import duck

log = logging.getLogger(__name__)
DDL = Path(__file__).resolve().parents[2] / "sql" / "09_constellation_ddl.sql"
DEMAND_WEEKS, EXPOSURE_DAYS, WASTE_HORIZON_DAYS = 8, 14, 180
ABC = {"A": (98.0, 2.05), "B": (95.0, 1.65), "C": (90.0, 1.28)}
REQUIRED = [("mart", "fact_sales"), ("mart", "fact_hospital_demand"), ("inv", "fact_inventory_snapshot"),
            ("inv", "agg_stock_daily"), ("inv", "fact_inbound_shipment"), ("inv", "fact_production_batch")]
TRC_TABLES = [("trc", "fact_excursion_event"), ("trc", "fact_shipment_traceability")]


def _has(con, schema: str, table: str) -> bool:
    return con.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = ? AND table_name = ?",
                       [schema, table]).fetchone()[0] > 0


def init_con(con) -> bool:
    missing = [f"{s}.{t}" for s, t in REQUIRED if not _has(con, s, t)]
    if missing:
        raise RuntimeError(f"constellation needs the SDI and IER marts first; missing {missing}")
    con.execute(DDL.read_text())
    has_trc = all(_has(con, s, t) for s, t in TRC_TABLES)
    if not has_trc:
        log.warning("TRC mart not loaded - cold-chain measures of the constellation are 0 / NULL")
    return has_trc


def _trc_views(con, has_trc: bool) -> None:
    """Cold-chain inputs at warehouse x medicine x day. In-transit excursions belong to the DESTINATION warehouse
    of the shipment the logger travelled with."""
    if has_trc:
        con.execute("""
            CREATE OR REPLACE TEMP VIEW v_exc AS
            WITH dest AS (SELECT shipment_id, any_value(warehouse_sk) warehouse_sk
                          FROM trc.fact_shipment_traceability GROUP BY 1)
            SELECT CAST(e.start_ts AS DATE) dt, w.warehouse_id, m.medicine_id, e.excursion_id,
                   e.duration_min, coalesce(e.packs_exposed, 0) packs_exposed, coalesce(e.value_exposed_usd, 0) value_exposed_usd
            FROM trc.fact_excursion_event e
            LEFT JOIN dest s ON s.shipment_id = e.shipment_id
            JOIN inv.dim_warehouse w ON w.warehouse_sk = CASE WHEN e.warehouse_sk > 0 THEN e.warehouse_sk ELSE s.warehouse_sk END
            JOIN mart.dim_medicine m ON m.medicine_sk = e.medicine_sk""")
        con.execute("""
            CREATE OR REPLACE TEMP VIEW v_reject AS
            SELECT d.full_date dt, w.warehouse_id, m.medicine_id, t.shipment_id, t.received_packs
            FROM trc.fact_shipment_traceability t
            JOIN mart.dim_date d ON d.date_key = t.delivery_date_key
            JOIN inv.dim_warehouse w ON w.warehouse_sk = t.warehouse_sk
            JOIN mart.dim_medicine m ON m.medicine_sk = t.medicine_sk
            WHERE t.cold_chain_status = 'Excursion - reject candidate'""")
    else:
        con.execute("""CREATE OR REPLACE TEMP VIEW v_exc AS SELECT NULL::DATE dt, NULL::VARCHAR warehouse_id,
                       NULL::VARCHAR medicine_id, NULL::BIGINT excursion_id, NULL::DOUBLE duration_min,
                       0::BIGINT packs_exposed, 0::DOUBLE value_exposed_usd WHERE false""")
        con.execute("""CREATE OR REPLACE TEMP VIEW v_reject AS SELECT NULL::DATE dt, NULL::VARCHAR warehouse_id,
                       NULL::VARCHAR medicine_id, NULL::VARCHAR shipment_id, 0::BIGINT received_packs WHERE false""")


def _base_views(con) -> None:
    con.execute("""
        CREATE OR REPLACE TEMP VIEW v_sales AS
        SELECT d.full_date dt, f.source_warehouse_id warehouse_id, m.medicine_id, f.quantity_packs, f.net_sales_usd,
               f.gross_margin_usd, f.cogs_usd, c.channel_group = 'Hospital' is_hospital
        FROM mart.fact_sales f
        JOIN mart.dim_date d ON d.date_key = f.sale_date_key
        JOIN mart.dim_medicine m ON m.medicine_sk = f.medicine_sk
        JOIN mart.dim_channel c ON c.channel_sk = f.channel_sk""")
    con.execute("""
        CREATE OR REPLACE TEMP VIEW v_inbound AS
        SELECT dd.full_date delivery_day, ds.full_date dispatch_day, w.warehouse_id, m.medicine_id, f.shipped_packs,
               f.received_packs, f.lead_time_days, f.otif_flag = 'Y' otif, f.freight_cost_usd
        FROM inv.fact_inbound_shipment f
        LEFT JOIN mart.dim_date dd ON dd.date_key = f.delivery_date_key
        LEFT JOIN mart.dim_date ds ON ds.date_key = f.dispatch_date_key
        JOIN inv.dim_warehouse w ON w.warehouse_sk = f.warehouse_sk
        JOIN mart.dim_medicine m ON m.medicine_sk = f.medicine_sk""")
    con.execute("""
        CREATE OR REPLACE TEMP VIEW v_price AS
        SELECT medicine_id, any_value(medicine_sk) medicine_sk, any_value(wholesale_price_usd) wholesale_price_usd,
               any_value(generic_name) generic_name, any_value(therapeutic_class) therapeutic_class,
               any_value(cold_chain_flag) = 'Y' cold_chain, coalesce(any_value(reorder_review_cycle_days), 7) review_days,
               coalesce(any_value(min_remaining_shelf_life_days), 0) min_rsl_days
        FROM mart.dim_medicine WHERE is_current AND medicine_sk > 0 GROUP BY 1""")


# --------------------------------------------------------------------------- weekly integrated fact
def build_position_weekly(con) -> int:
    con.execute("DELETE FROM con.fact_inventory_position_weekly")
    return con.execute("""
        INSERT INTO con.fact_inventory_position_weekly
        WITH s AS (SELECT date_trunc('week', dt)::DATE wk, warehouse_id, medicine_id, sum(quantity_packs) packs,
                          count(*) txns, sum(net_sales_usd) net, sum(gross_margin_usd) gm,
                          100.0 * sum(quantity_packs) FILTER (WHERE is_hospital) / nullif(sum(quantity_packs), 0) hosp
                   FROM v_sales GROUP BY ALL),
        i AS (SELECT date_trunc('week', delivery_day)::DATE wk, warehouse_id, medicine_id, sum(received_packs) rcv,
                     count(*) lines, count(*) FILTER (WHERE otif) otif
              FROM v_inbound WHERE delivery_day IS NOT NULL   -- delivered after the stock date = still in transit
                AND delivery_day <= (SELECT max(snapshot_date) FROM inv.agg_stock_daily) GROUP BY ALL),
        k AS (SELECT date_trunc('week', a.snapshot_date)::DATE wk, a.warehouse_id, a.medicine_id,
                     arg_max(a.available_packs, a.snapshot_date) eow_av, arg_max(a.closing_packs, a.snapshot_date) eow_cl,
                     arg_max(a.stock_value_usd, a.snapshot_date) eow_val, arg_max(a.exp_30_value_usd, a.snapshot_date) e30,
                     arg_max(a.exp_30_value_usd + a.exp_60_value_usd + a.exp_90_value_usd, a.snapshot_date) e90,
                     avg(a.available_packs) avg_av, sum(a.shipped_packs) outb, sum(a.expired_packs) expd, sum(a.damaged_packs) dmg,
                     count(*) FILTER (WHERE a.stock_status = 'Stockout') so,
                     count(*) FILTER (WHERE a.stock_status = 'Below safety') bs,
                     count(*) FILTER (WHERE a.stock_status = 'Overstock') os,
                     count(*) FILTER (WHERE a.stock_status NOT IN ('Inactive', 'On hold')) active_days
              FROM inv.agg_stock_daily a GROUP BY ALL),
        x AS (SELECT date_trunc('week', dt)::DATE wk, warehouse_id, medicine_id, count(*) n, sum(duration_min) mins,
                     sum(packs_exposed) px, sum(value_exposed_usd) vx FROM v_exc GROUP BY ALL),
        r AS (SELECT date_trunc('week', dt)::DATE wk, warehouse_id, medicine_id, sum(received_packs) rej
              FROM v_reject GROUP BY ALL),
        keys AS (SELECT wk, warehouse_id, medicine_id FROM s UNION SELECT wk, warehouse_id, medicine_id FROM i
                 UNION SELECT wk, warehouse_id, medicine_id FROM k UNION SELECT wk, warehouse_id, medicine_id FROM x)
        SELECT keys.wk, CAST(strftime(keys.wk, '%Y%m%d') AS INTEGER), coalesce(w.warehouse_sk, -1), coalesce(p.medicine_sk, -1),
               keys.warehouse_id, keys.medicine_id,
               coalesce(k.outb, 0), coalesce(s.packs, 0), coalesce(s.txns, 0), coalesce(s.net, 0), coalesce(s.gm, 0), round(s.hosp, 1),
               coalesce(i.rcv, 0), coalesce(i.lines, 0), coalesce(i.otif, 0),
               coalesce(k.eow_av, 0), coalesce(k.eow_cl, 0), coalesce(k.eow_val, 0), coalesce(k.e30, 0), coalesce(k.e90, 0),
               round(coalesce(k.avg_av, 0), 1), coalesce(k.expd, 0), coalesce(k.dmg, 0),
               round((coalesce(k.expd, 0) + coalesce(k.dmg, 0)) * coalesce(p.wholesale_price_usd, 0), 2),
               coalesce(k.so, 0), coalesce(k.bs, 0), coalesce(k.os, 0),
               coalesce(x.n, 0), round(coalesce(x.mins, 0), 1), coalesce(x.px, 0), round(coalesce(x.vx, 0), 2),
               coalesce(r.rej, 0),
               round(coalesce(k.eow_av, 0) / nullif(coalesce(k.outb, 0) / 7.0, 0), 1),
               round(100.0 * (k.active_days - k.so) / nullif(k.active_days, 0), 1)
        FROM keys
        LEFT JOIN s USING (wk, warehouse_id, medicine_id) LEFT JOIN i USING (wk, warehouse_id, medicine_id)
        LEFT JOIN k USING (wk, warehouse_id, medicine_id) LEFT JOIN x USING (wk, warehouse_id, medicine_id)
        LEFT JOIN r USING (wk, warehouse_id, medicine_id)
        LEFT JOIN inv.dim_warehouse w ON w.warehouse_id = keys.warehouse_id
        LEFT JOIN v_price p ON p.medicine_id = keys.medicine_id
        WHERE keys.warehouse_id IS NOT NULL AND keys.warehouse_id <> 'UNKNOWN'
        ORDER BY 1, 5, 6""").fetchone()[0]


# --------------------------------------------------------------------------- replenishment plan
def _plan_inputs(con, as_of) -> pd.DataFrame:
    return con.execute(f"""
        WITH win AS (SELECT DATE '{as_of}' - INTERVAL {DEMAND_WEEKS * 7 - 1} DAY lo, DATE '{as_of}' hi),
        -- agg_stock_daily is dense (one row per warehouse x medicine x day since first stock) -> no gap filling needed
        dem AS (SELECT a.warehouse_id, a.medicine_id, avg(a.shipped_packs) d, stddev_samp(a.shipped_packs) sd
                FROM inv.agg_stock_daily a, win WHERE a.snapshot_date BETWEEN win.lo AND win.hi
                  AND a.warehouse_id <> 'UNKNOWN' GROUP BY ALL),
        sig AS (SELECT s.medicine_id,
                       sum(s.quantity_packs) FILTER (WHERE s.dt BETWEEN win.lo AND win.hi) /
                         nullif(sum(s.quantity_packs) FILTER (WHERE s.dt BETWEEN win.lo - INTERVAL 364 DAY
                                                                  AND win.hi - INTERVAL 364 DAY), 0) sales_trend,
                       sum(s.quantity_packs) FILTER (WHERE s.is_hospital AND s.dt > win.hi - INTERVAL 12 WEEK AND s.dt <= win.hi) /
                         nullif(sum(s.quantity_packs) FILTER (WHERE s.dt > win.hi - INTERVAL 12 WEEK AND s.dt <= win.hi), 0) hosp_share,
                       sum(s.gross_margin_usd) FILTER (WHERE s.dt > win.hi - INTERVAL 52 WEEK AND s.dt <= win.hi) /
                         nullif(sum(s.quantity_packs) FILTER (WHERE s.dt > win.hi - INTERVAL 52 WEEK AND s.dt <= win.hi), 0) margin_per_pack
                FROM v_sales s, win GROUP BY 1),
        trend AS (SELECT m.medicine_id, avg(h.demand_trend_index) ti
                  FROM mart.fact_hospital_demand h JOIN mart.dim_date d ON d.date_key = h.month_date_key
                  JOIN mart.dim_medicine m ON m.medicine_sk = h.medicine_sk
                  WHERE d.full_date > DATE '{as_of}' - INTERVAL 3 MONTH AND d.full_date <= DATE '{as_of}' GROUP BY 1),
        prod AS (SELECT m.medicine_id, avg(f.order_to_release_days) lt, stddev_samp(f.order_to_release_days) sd
                 FROM inv.fact_production_batch f JOIN mart.dim_medicine m ON m.medicine_sk = f.medicine_sk
                 WHERE f.order_to_release_days IS NOT NULL GROUP BY 1),
        prod_all AS (SELECT avg(order_to_release_days) lt, stddev_samp(order_to_release_days) sd FROM inv.fact_production_batch),
        tr_wm AS (SELECT warehouse_id, medicine_id, avg(lead_time_days) lt, stddev_samp(lead_time_days) sd, count(*) n
                  FROM v_inbound WHERE lead_time_days IS NOT NULL GROUP BY ALL),
        tr_w AS (SELECT warehouse_id, avg(lead_time_days) lt, stddev_samp(lead_time_days) sd
                 FROM v_inbound WHERE lead_time_days IS NOT NULL GROUP BY ALL),
        stock AS (SELECT warehouse_id, medicine_id, available_packs FROM inv.agg_stock_daily WHERE snapshot_date = DATE '{as_of}'),
        transit AS (SELECT warehouse_id, medicine_id, sum(shipped_packs) packs FROM v_inbound
                    WHERE dispatch_day <= DATE '{as_of}' AND (delivery_day IS NULL OR delivery_day > DATE '{as_of}')
                    GROUP BY ALL),
        expo AS (SELECT warehouse_id, medicine_id, sum(packs_exposed) px FROM v_exc
                 WHERE dt > DATE '{as_of}' - INTERVAL {EXPOSURE_DAYS} DAY AND dt <= DATE '{as_of}' GROUP BY ALL),
        rej AS (SELECT warehouse_id, medicine_id, sum(received_packs) rp FROM v_reject
                WHERE dt > DATE '{as_of}' - INTERVAL {EXPOSURE_DAYS} DAY AND dt <= DATE '{as_of}' GROUP BY ALL),
        abc_src AS (SELECT medicine_id, sum(net_sales_usd) net FROM v_sales
                    WHERE dt > DATE '{as_of}' - INTERVAL 12 WEEK AND dt <= DATE '{as_of}' GROUP BY 1),
        abc AS (SELECT medicine_id, CASE WHEN sum(net) OVER (ORDER BY net DESC ROWS UNBOUNDED PRECEDING) - net
                                              < 0.80 * sum(net) OVER () THEN 'A'
                                         WHEN sum(net) OVER (ORDER BY net DESC ROWS UNBOUNDED PRECEDING) - net
                                              < 0.95 * sum(net) OVER () THEN 'B' ELSE 'C' END cls FROM abc_src)
        SELECT dem.warehouse_id, dem.medicine_id, w.warehouse_sk, p.medicine_sk, p.generic_name, p.therapeutic_class,
               p.cold_chain, p.review_days, p.wholesale_price_usd, coalesce(abc.cls, 'C') abc_class,
               dem.d, coalesce(dem.sd, 0) sd, coalesce(sig.hosp_share, 0) hosp_share,
               coalesce(sig.sales_trend, 1.0) sales_trend, coalesce(trend.ti, 1.0) trend_index,
               coalesce(sig.margin_per_pack, 0) margin_per_pack,
               coalesce(prod.lt, prod_all.lt) prod_lt, coalesce(prod.sd, prod_all.sd, 0) prod_sd,
               CASE WHEN tr_wm.n >= 3 THEN tr_wm.lt ELSE coalesce(tr_w.lt, 3) END transit_lt,
               CASE WHEN tr_wm.n >= 3 THEN coalesce(tr_wm.sd, 0) ELSE coalesce(tr_w.sd, 1) END transit_sd,
               coalesce(stock.available_packs, 0) available_packs, coalesce(transit.packs, 0) in_transit,
               coalesce(expo.px, 0) + coalesce(rej.rp, 0) exposed_packs
        FROM dem
        JOIN inv.dim_warehouse w ON w.warehouse_id = dem.warehouse_id
        JOIN v_price p ON p.medicine_id = dem.medicine_id
        CROSS JOIN prod_all
        LEFT JOIN trend ON trend.medicine_id = dem.medicine_id
        LEFT JOIN sig ON sig.medicine_id = dem.medicine_id
        LEFT JOIN prod ON prod.medicine_id = dem.medicine_id
        LEFT JOIN tr_wm ON tr_wm.warehouse_id = dem.warehouse_id AND tr_wm.medicine_id = dem.medicine_id
        LEFT JOIN tr_w ON tr_w.warehouse_id = dem.warehouse_id
        LEFT JOIN stock ON stock.warehouse_id = dem.warehouse_id AND stock.medicine_id = dem.medicine_id
        LEFT JOIN transit ON transit.warehouse_id = dem.warehouse_id AND transit.medicine_id = dem.medicine_id
        LEFT JOIN expo ON expo.warehouse_id = dem.warehouse_id AND expo.medicine_id = dem.medicine_id
        LEFT JOIN rej ON rej.warehouse_id = dem.warehouse_id AND rej.medicine_id = dem.medicine_id
        LEFT JOIN abc ON abc.medicine_id = dem.medicine_id
        ORDER BY 1, 2""").df()


def build_lot_expiry_forecast(con, label: str, as_of, demand: pd.DataFrame) -> pd.DataFrame:
    """FEFO sell-down of the lots on hand: lot n sells only after lots 1..n-1 (earlier expiry) and only until its
    last sellable dt (days_to_expiry - minimum remaining shelf life accepted by customers)."""
    con.register("plan_demand", demand[["warehouse_id", "medicine_id", "d_adj"]])
    con.execute("DELETE FROM con.fact_lot_expiry_forecast WHERE plan_label = ?", [label])
    con.execute(f"""
        INSERT INTO con.fact_lot_expiry_forecast
        WITH lots AS (
            SELECT w.warehouse_id, m.medicine_id, f.warehouse_lot_id, e.full_date expiry_date, f.days_to_expiry,
                   f.available_packs, f.wholesale_price_usd unit_value, p.min_rsl_days
            FROM inv.fact_inventory_snapshot f
            JOIN mart.dim_date d ON d.date_key = f.snapshot_date_key
            LEFT JOIN mart.dim_date e ON e.date_key = f.expiry_date_key
            JOIN inv.dim_warehouse w ON w.warehouse_sk = f.warehouse_sk
            JOIN mart.dim_medicine m ON m.medicine_sk = f.medicine_sk
            JOIN v_price p ON p.medicine_id = m.medicine_id
            WHERE d.full_date = DATE '{as_of}' AND f.available_packs > 0),
        seq AS (SELECT l.*, coalesce(pd.d_adj, 0) d,
                       coalesce(sum(available_packs) OVER (PARTITION BY warehouse_id, medicine_id ORDER BY days_to_expiry,
                                warehouse_lot_id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) ahead
                FROM lots l LEFT JOIN plan_demand pd USING (warehouse_id, medicine_id)),
        sim AS (SELECT *, CASE WHEN days_to_expiry > {WASTE_HORIZON_DAYS} THEN available_packs
                               ELSE least(available_packs, greatest(0, floor(d * greatest(days_to_expiry - min_rsl_days, 0)) - ahead))
                          END sellable FROM seq)
        SELECT ?, DATE '{as_of}', warehouse_id, medicine_id, warehouse_lot_id, expiry_date, days_to_expiry,
               available_packs, ahead, sellable, available_packs - sellable, unit_value,
               round((available_packs - sellable) * unit_value, 2)
        FROM sim""", [label])
    con.unregister("plan_demand")
    return con.execute("""SELECT warehouse_id, medicine_id, sum(forecast_waste_packs) waste, sum(forecast_waste_value_usd) waste_value
                          FROM con.fact_lot_expiry_forecast WHERE plan_label = ? GROUP BY ALL""", [label]).df()


def _transfers(df: pd.DataFrame) -> pd.DataFrame:
    """Greedy: for every medicine, warehouses at/below their reorder point take stock from the warehouse with the
    largest surplus above its own order-up-to level; a donor never goes below its order-up-to level."""
    df["transfer_from_warehouse"], df["transfer_packs"] = None, 0
    for _, g in df.groupby("medicine_id"):
        surplus = {r.warehouse_id: int(r.surplus_packs) for r in g.itertuples() if r.surplus_packs > 0 and r.d_adj > 0
                   or (r.surplus_packs > 0 and r.d_adj == 0)}
        needy = g[(g.inventory_position_packs <= g.reorder_point_packs) & (g.d_adj > 0)].sort_values("days_of_cover")
        for idx, r in needy.iterrows():
            need = int(math.ceil(r.order_up_to_packs - r.inventory_position_packs))
            donors = [(w, s) for w, s in surplus.items() if w != r.warehouse_id and s > 0]
            if need <= 0 or not donors:
                continue
            w, s = max(donors, key=lambda t: t[1])
            qty = min(need, s)
            if qty < max(1, 0.25 * need):         # a token transfer is not worth a truck - order instead
                continue
            df.at[idx, "transfer_from_warehouse"], df.at[idx, "transfer_packs"] = w, qty
            surplus[w] = s - qty
    return df


def build_replenishment_plan(con, label: str, as_of) -> dict:
    df = _plan_inputs(con, as_of)
    if df.empty:
        return {"plan_rows": 0}
    df["signal"] = (1 + df.hosp_share * (df.trend_index - 1) + (1 - df.hosp_share) * (df.sales_trend - 1)).clip(0.80, 1.30)
    df["d_adj"] = df.d * df.signal
    df["sd"] = df.sd * df.signal
    df["lead_t"] = df.prod_lt + df.transit_lt
    df["lt_sd"] = (df.prod_sd ** 2 + df.transit_sd ** 2) ** 0.5
    df["service_level_pct"] = df.abc_class.map(lambda c: ABC[c][0])
    df["z"] = df.abc_class.map(lambda c: ABC[c][1])
    df["ss"] = df.z * (df.lead_t * df.sd ** 2 + df.d_adj ** 2 * df.lt_sd ** 2) ** 0.5
    df["rop"] = df.d_adj * df.lead_t + df.ss
    df["s_level"] = df.d_adj * (df.lead_t + df.review_days) + df.ss

    waste = build_lot_expiry_forecast(con, label, as_of, df)
    df = df.merge(waste, on=["warehouse_id", "medicine_id"], how="left").fillna({"waste": 0, "waste_value": 0})
    df["qa_hold"] = df[["exposed_packs", "available_packs"]].min(axis=1)
    df["qa_hold"] = (df.qa_hold.clip(upper=(df.available_packs - df.waste).clip(lower=0))).astype(int)
    df["usable"] = (df.available_packs - df.waste - df.qa_hold).clip(lower=0).astype(int)
    df["inventory_position_packs"] = (df.usable + df.in_transit).astype(int)
    df["days_of_cover"] = (df.usable / df.d_adj.where(df.d_adj > 0)).round(1)
    df["reorder_point_packs"], df["order_up_to_packs"] = df.rop, df.s_level
    df["surplus_packs"] = (df.inventory_position_packs - df.s_level).round().astype(int)
    df = _transfers(df)

    gap = (df.s_level - df.inventory_position_packs - df.transfer_packs).clip(lower=0)
    df["order_packs"] = gap.where((df.inventory_position_packs <= df.rop) & (df.d_adj > 0), 0).apply(math.ceil).astype(int)
    df["order_value_usd"] = (df.order_packs * df.wholesale_price_usd).round(2)
    df["margin_at_risk_usd"] = ((df.d_adj * df.lead_t - df.inventory_position_packs - df.transfer_packs).clip(lower=0)
                                * df.margin_per_pack).round(2)

    def decide(r):
        if r.qa_hold > 0:
            return "QA hold", 1, f"{int(r.qa_hold)} packs exposed to a cold-chain excursion in the last {EXPOSURE_DAYS} days"
        if r.d_adj > 0 and r.inventory_position_packs < r.ss and r.transfer_packs == 0:
            return "Expedite", 1, (f"position {int(r.inventory_position_packs)} < safety stock {r.ss:.0f}; "
                                   f"cover {r.days_of_cover if r.days_of_cover == r.days_of_cover else 0:.0f} d vs lead time {r.lead_t:.0f} d")
        if r.transfer_packs > 0:
            return "Transfer in", 2, f"{int(r.transfer_packs)} packs surplus at {r.transfer_from_warehouse} (faster and cheaper than production)"
        if r.d_adj > 0 and r.inventory_position_packs <= r.rop:
            return "Order now", 2, f"position {int(r.inventory_position_packs)} <= reorder point {r.rop:.0f}"
        if r.waste > 0:
            return "Markdown / transfer out", 3, f"{int(r.waste)} packs (${r.waste_value:,.0f}) will expire before they can be sold"
        if r.available_packs > 0 and (r.d_adj == 0 or r.inventory_position_packs > 2 * r.s_level):
            return "Reduce", 4, "no demand in 8 weeks" if r.d_adj == 0 else f"position > 2x order-up-to level ({r.s_level:.0f})"
        return "OK", 5, "within policy"
    df[["action", "priority", "reason"]] = df.apply(lambda r: pd.Series(decide(r)), axis=1)
    df = df[~((df.d_adj == 0) & (df.available_packs == 0) & (df.in_transit == 0))]   # inactive pairs: nothing to plan

    out = pd.DataFrame({
        "plan_date": pd.to_datetime(as_of).date(), "plan_label": label, "warehouse_sk": df.warehouse_sk,
        "medicine_sk": df.medicine_sk, "warehouse_id": df.warehouse_id, "medicine_id": df.medicine_id,
        "generic_name": df.generic_name, "therapeutic_class": df.therapeutic_class, "cold_chain": df.cold_chain,
        "abc_class": df.abc_class, "service_level_pct": df.service_level_pct, "z": df.z,
        "demand_per_day": df.d_adj.round(2), "demand_sd_per_day": df.sd.round(2), "sales_trend_index": df.sales_trend.round(3),
        "hospital_trend_index": df.trend_index.round(3), "demand_signal_index": df.signal.round(3),
        "lead_time_days": df.lead_t.round(1), "lead_time_sd_days": df.lt_sd.round(1), "review_days": df.review_days,
        "safety_stock_packs": df.ss.round(0), "reorder_point_packs": df.rop.round(0), "order_up_to_packs": df.s_level.round(0),
        "available_packs": df.available_packs, "forecast_waste_packs": df.waste.astype(int),
        "forecast_waste_value_usd": df.waste_value.round(2), "qa_hold_packs": df.qa_hold, "usable_packs": df.usable,
        "in_transit_packs": df.in_transit, "inventory_position_packs": df.inventory_position_packs,
        "days_of_cover": df.days_of_cover, "surplus_packs": df.surplus_packs, "order_packs": df.order_packs,
        "order_value_usd": df.order_value_usd,
        "margin_at_risk_usd": df.margin_at_risk_usd, "transfer_from_warehouse": df.transfer_from_warehouse,
        "transfer_packs": df.transfer_packs.astype(int), "action": df.action, "priority": df.priority, "reason": df.reason})
    con.execute("DELETE FROM con.fact_replenishment_plan WHERE plan_label = ?", [label])
    con.register("plan_out", out)
    con.execute("INSERT INTO con.fact_replenishment_plan SELECT * FROM plan_out")
    con.unregister("plan_out")
    return {"plan_rows": len(out), **{f"action_{k}": int(v) for k, v in out.action.value_counts().items()}}


# --------------------------------------------------------------------------- enterprise KPIs
def build_enterprise_kpis(con, has_trc: bool) -> int:
    trc_exc = ("SELECT date_trunc('month', start_ts)::DATE m, count(*) n, sum(value_exposed_usd) v "
               "FROM trc.fact_excursion_event GROUP BY 1") if has_trc else \
              "SELECT NULL::DATE m, NULL::BIGINT n, NULL::DOUBLE v WHERE false"
    trc_rej = ("SELECT date_trunc('month', d.full_date)::DATE m, count(DISTINCT t.shipment_id) n "
               "FROM trc.fact_shipment_traceability t JOIN mart.dim_date d ON d.date_key = t.delivery_date_key "
               "WHERE t.cold_chain_status = 'Excursion - reject candidate' GROUP BY 1") if has_trc else \
              "SELECT NULL::DATE m, NULL::BIGINT n WHERE false"
    con.execute("DELETE FROM con.agg_enterprise_kpi_monthly")
    return con.execute(f"""
        INSERT INTO con.agg_enterprise_kpi_monthly
        WITH s AS (SELECT date_trunc('month', dt)::DATE m, sum(quantity_packs) q, sum(net_sales_usd) net,
                          sum(gross_margin_usd) gm, sum(cogs_usd) cogs FROM v_sales GROUP BY 1),
        h AS (SELECT date_trunc('month', d.full_date)::DATE m, sum(forecast_packs) fc, sum(consumed_packs) cons,
                     sum(unfulfilled_packs) unf
              FROM mart.fact_hospital_demand f JOIN mart.dim_date d ON d.date_key = f.month_date_key GROUP BY 1),
        day_tot AS (SELECT snapshot_date, sum(stock_value_usd) v,
                           count(*) FILTER (WHERE stock_status NOT IN ('Inactive', 'On hold')) active,
                           count(*) FILTER (WHERE stock_status = 'Stockout') so,
                           sum(stock_value_usd) FILTER (WHERE stock_status = 'Overstock') ov,
                           sum(exp_30_value_usd + exp_60_value_usd + exp_90_value_usd) e90
                    FROM inv.agg_stock_daily GROUP BY 1),
        k AS (SELECT date_trunc('month', snapshot_date)::DATE m, avg(v) avg_v, sum(so) so, sum(active) active,
                     arg_max(ov, snapshot_date) ov, arg_max(e90, snapshot_date) e90 FROM day_tot GROUP BY 1),
        wst AS (SELECT date_trunc('month', a.snapshot_date)::DATE m,
                       sum((a.expired_packs + a.damaged_packs) * p.wholesale_price_usd) v,
                       sum(a.shipped_packs * p.wholesale_price_usd) outv
                FROM inv.agg_stock_daily a JOIN v_price p USING (medicine_id) GROUP BY 1),
        fefo AS (SELECT month_start m, 100 - 100.0 * sum(strict_violation_lot_days) / nullif(sum(pick_lot_days), 0) pct
                 FROM inv.agg_fefo_monthly GROUP BY 1),
        ib AS (SELECT date_trunc('month', delivery_day)::DATE m, 100.0 * count(*) FILTER (WHERE otif) / count(*) otif,
                      sum(freight_cost_usd) fr FROM v_inbound WHERE delivery_day IS NOT NULL GROUP BY 1),
        pr AS (SELECT date_trunc('month', d.full_date)::DATE m, sum(released_packs) rel,
                      100.0 * sum(actual_packs - rejected_packs) / nullif(sum(actual_packs), 0) yld
               FROM inv.fact_production_batch f JOIN mart.dim_date d ON d.date_key = f.release_date_key GROUP BY 1),
        x AS ({trc_exc}), rj AS ({trc_rej})
        SELECT s.m, s.q, round(s.net, 2), round(s.gm, 2), round(100 * s.gm / nullif(s.net, 0), 2),
               h.fc, h.cons, h.unf, round(100.0 * h.cons / nullif(h.cons + h.unf, 0), 2),
               round(k.avg_v, 2), round(12 * wst.outv / nullif(k.avg_v, 0), 2), round(365 / nullif(12 * wst.outv / nullif(k.avg_v, 0), 0), 1),
               round(100.0 * k.so / nullif(k.active, 0), 2), round(k.ov, 2), round(wst.v, 2), round(k.e90, 2),
               round(fefo.pct, 2), round(ib.otif, 2), round(ib.fr, 2), x.n, round(x.v, 2), rj.n, pr.rel, round(pr.yld, 2)
        FROM s LEFT JOIN h USING (m) LEFT JOIN k USING (m) LEFT JOIN wst USING (m) LEFT JOIN fefo USING (m)
        LEFT JOIN ib USING (m) LEFT JOIN pr USING (m) LEFT JOIN x USING (m) LEFT JOIN rj USING (m)
        ORDER BY 1""").fetchone()[0]


def record_refresh_kpis(con, label: str, as_of) -> dict:
    kpis = con.execute("""
        SELECT count(*) FILTER (WHERE action IN ('Expedite', 'Order now')) replenish_lines,
               sum(order_value_usd) order_value_usd,
               count(*) FILTER (WHERE action = 'Transfer in') transfer_lines, sum(transfer_packs) transfer_packs,
               sum(forecast_waste_value_usd) forecast_waste_value_usd, sum(qa_hold_packs) qa_hold_packs,
               count(*) FILTER (WHERE action = 'Expedite') expedite_lines,
               count(*) FILTER (WHERE available_packs = 0 AND demand_per_day > 0) stockout_pairs,
               100.0 * count(*) FILTER (WHERE action = 'OK') / count(*) healthy_pct,
               median(days_of_cover) median_days_of_cover
        FROM con.fact_replenishment_plan WHERE plan_label = ?""", [label]).df().iloc[0].to_dict()
    last = con.execute("""SELECT avg_stock_value_usd, inventory_turns_annualised, stockout_rate_pct, waste_value_usd,
                                 hospital_fill_rate_pct, inbound_otif_pct
                          FROM con.agg_enterprise_kpi_monthly WHERE month_start = date_trunc('month', ?::DATE)""", [as_of]).df()
    if not last.empty:
        kpis.update({f"month_{k}": v for k, v in last.iloc[0].to_dict().items()})
    con.execute("DELETE FROM con.kpi_refresh_history WHERE plan_label = ?", [label])
    con.executemany("INSERT INTO con.kpi_refresh_history VALUES (?, ?, current_timestamp, ?, ?)",
                    [[label, as_of, k, None if v is None or v != v else float(v)] for k, v in kpis.items()])
    return kpis


# --------------------------------------------------------------------------- entry point
def load_constellation(plan_label: str | None = None) -> dict:
    t0 = time.perf_counter()
    out: dict = {}
    with duck() as con:
        has_trc = init_con(con)
        _base_views(con)
        _trc_views(con, has_trc)
        as_of = con.execute("SELECT max(snapshot_date) FROM inv.agg_stock_daily").fetchone()[0]
        label = plan_label or f"asof_{as_of:%Y%m%d}"
        con.execute("BEGIN TRANSACTION")
        try:
            out["position_weekly_rows"] = build_position_weekly(con)
            out.update(build_replenishment_plan(con, label, as_of))
            out["kpi_monthly_rows"] = build_enterprise_kpis(con, has_trc)
            out["refresh_kpis"] = record_refresh_kpis(con, label, as_of)
            con.execute("INSERT INTO con.etl_load_log VALUES (current_timestamp, 'load_constellation', ?, ?, ?)",
                        [label, out["position_weekly_rows"] + out["plan_rows"], time.perf_counter() - t0])
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        con.execute("CHECKPOINT")
    out.update(plan_label=label, as_of=str(as_of), has_trc=has_trc, duration_s=round(time.perf_counter() - t0, 2))
    log.info("constellation load: %s", out)
    return out


def reconcile() -> dict:
    """Drill-across must not double count: every additive measure of the weekly constellation fact must equal its
    source fact exactly (sales -> SDI, receipts / outbound / expired -> IER)."""
    checks = {
        "demand": ("SELECT sum(demand_packs) FROM con.fact_inventory_position_weekly",
                   """SELECT sum(quantity_packs) FROM mart.fact_sales
                      WHERE source_warehouse_id IN (SELECT warehouse_id FROM inv.dim_warehouse WHERE warehouse_sk > 0)"""),
        "receipts": ("SELECT sum(receipts_packs) FROM con.fact_inventory_position_weekly",
                     """SELECT sum(f.received_packs) FROM inv.fact_inbound_shipment f
                        JOIN mart.dim_date d ON d.date_key = f.delivery_date_key
                        WHERE f.delivery_date_key > 0 AND f.warehouse_sk > 0
                          AND d.full_date <= (SELECT max(snapshot_date) FROM inv.agg_stock_daily)"""),
        "outbound": ("SELECT sum(outbound_packs) FROM con.fact_inventory_position_weekly",
                     "SELECT sum(shipped_packs) FROM inv.agg_stock_daily WHERE warehouse_id <> 'UNKNOWN'"),
        "expired": ("SELECT sum(expired_packs) FROM con.fact_inventory_position_weekly",
                    "SELECT sum(expired_packs) FROM inv.agg_stock_daily WHERE warehouse_id <> 'UNKNOWN'"),
    }
    res, bad = {}, []
    with duck(read_only=True) as con:
        for k, (a, b) in checks.items():
            va, vb = (con.execute(a).fetchone()[0] or 0), (con.execute(b).fetchone()[0] or 0)
            res[f"con_{k}"], res[f"src_{k}"] = va, vb
            if va != vb:
                bad.append(k)
    if bad:
        raise ValueError(f"constellation reconciliation failed for {bad}: {res}")
    return res


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    import sys
    print(load_constellation(sys.argv[1] if len(sys.argv) > 1 else None))
    print(reconcile())
