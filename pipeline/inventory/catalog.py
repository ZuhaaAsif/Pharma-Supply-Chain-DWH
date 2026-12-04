"""
Phase 2 analytical query catalog (Inventory, Expiry & Replenishment mart). Same contract as the SDI catalog:
every entry feeds one dashboard widget; `baseline` answers it from the lot-day snapshot fact (star join),
`optimized` from the pre-aggregated inv.agg_* tables. pipeline.query.runner times both -> ops.query_log,
so the existing query-performance dashboard shows the Phase 2 widgets next to the Phase 1 ones.
"""

LAST_DAY_F = "(SELECT max(snapshot_date_key) FROM inv.fact_inventory_snapshot)"
LAST_DAY_A = "(SELECT max(snapshot_date) FROM inv.agg_stock_daily)"

CATALOG = [
    # ------------------------------------------------------------ A: stockout vs overstock monitoring
    dict(name="IA1_stock_position_by_warehouse", widget="Stock on hand & value by warehouse (latest day)",
         dashboard="IER A Stockout vs Overstock",
         baseline=f"""
            SELECT w.warehouse_name, count(DISTINCT f.medicine_sk) skus, sum(f.closing_packs) on_hand,
                   sum(f.available_packs) available, round(sum(f.stock_value_usd), 2) stock_value
            FROM inv.fact_inventory_snapshot f JOIN inv.dim_warehouse w USING (warehouse_sk)
            WHERE f.snapshot_date_key = {LAST_DAY_F} GROUP BY 1 ORDER BY stock_value DESC""",
         optimized=f"""
            SELECT warehouse_id, count(*) FILTER (WHERE lots > 0) skus, sum(closing_packs) on_hand,
                   sum(available_packs) available, round(sum(stock_value_usd), 2) stock_value
            FROM inv.agg_stock_daily WHERE snapshot_date = {LAST_DAY_A} GROUP BY 1 ORDER BY stock_value DESC"""),
    dict(name="IA2_stock_status_trend", widget="Warehouse x SKU pairs by stock status (weekly)",
         dashboard="IER A Stockout vs Overstock",
         baseline="""
            WITH d AS (SELECT dd.full_date, w.warehouse_id, f.medicine_sk, sum(f.available_packs) av, sum(f.shipped_packs) sh
                       FROM inv.fact_inventory_snapshot f JOIN mart.dim_date dd ON dd.date_key = f.snapshot_date_key
                       JOIN inv.dim_warehouse w USING (warehouse_sk) GROUP BY ALL)
            SELECT date_trunc('week', full_date) wk, count(*) FILTER (WHERE av = 0) zero_available,
                   count(*) FILTER (WHERE sh > 0) shipping_pairs FROM d GROUP BY 1 ORDER BY 1""",
         optimized="""
            SELECT date_trunc('week', snapshot_date) wk, stock_status, count(*) pair_days
            FROM inv.agg_stock_daily WHERE stock_status <> 'Inactive' GROUP BY 1, 2 ORDER BY 1, 2"""),
    dict(name="IA3_replenishment_list", widget="Replenishment recommendations (below reorder point)",
         dashboard="IER A Stockout vs Overstock",
         optimized=f"""
            SELECT a.warehouse_id, a.medicine_id, m.generic_name, a.stock_status, a.available_packs,
                   a.reorder_point_packs, a.days_of_cover, greatest(a.max_stock_packs - a.available_packs, 0) suggested_packs
            FROM inv.agg_stock_daily a JOIN mart.dim_medicine m ON m.medicine_id = a.medicine_id AND m.is_current
            WHERE a.snapshot_date = {LAST_DAY_A} AND a.stock_status IN ('Stockout', 'Below safety', 'Reorder')
            ORDER BY a.days_of_cover NULLS FIRST"""),
    # ------------------------------------------------------------ B: near-expiry risk matrix
    dict(name="IB1_expiry_matrix", widget="Near-expiry risk matrix (warehouse x 30/60/90-day band)",
         dashboard="IER B Near-Expiry Risk",
         baseline=f"""
            SELECT w.warehouse_name, b.band_label, sum(f.closing_packs) packs, round(sum(f.stock_value_usd), 2) value_at_risk
            FROM inv.fact_inventory_snapshot f JOIN inv.dim_warehouse w USING (warehouse_sk)
            JOIN inv.dim_shelf_life_band b USING (band_sk)
            WHERE f.snapshot_date_key = {LAST_DAY_F} AND f.days_to_expiry <= 90 GROUP BY 1, 2 ORDER BY 1, 2""",
         optimized=f"""
            SELECT warehouse_id, sum(exp_30_packs) p30, sum(exp_60_packs) p60, sum(exp_90_packs) p90,
                   round(sum(exp_30_value_usd), 2) v30, round(sum(exp_60_value_usd), 2) v60, round(sum(exp_90_value_usd), 2) v90
            FROM inv.agg_stock_daily WHERE snapshot_date = {LAST_DAY_A} GROUP BY 1 ORDER BY 1"""),
    dict(name="IB2_at_risk_value_trend", widget="Financial at-risk value trend (monthly average)",
         dashboard="IER B Near-Expiry Risk",
         baseline="""
            WITH d AS (SELECT dd.full_date, sum(f.stock_value_usd) FILTER (WHERE f.days_to_expiry <= 90) v
                       FROM inv.fact_inventory_snapshot f JOIN mart.dim_date dd ON dd.date_key = f.snapshot_date_key GROUP BY 1)
            SELECT date_trunc('month', full_date) m, round(avg(coalesce(v, 0)), 2) avg_at_risk FROM d GROUP BY 1 ORDER BY 1""",
         optimized="""
            WITH d AS (SELECT snapshot_date, sum(exp_30_value_usd + exp_60_value_usd + exp_90_value_usd) v
                       FROM inv.agg_stock_daily GROUP BY 1)
            SELECT date_trunc('month', snapshot_date) m, round(avg(v), 2) avg_at_risk FROM d GROUP BY 1 ORDER BY 1"""),
    dict(name="IB3_expiring_lots", widget="Lots expiring within 90 days (drill-through)",
         dashboard="IER B Near-Expiry Risk",
         optimized=f"""
            SELECT f.warehouse_lot_id, w.warehouse_id, m.generic_name, b.production_batch_id, f.days_to_expiry,
                   f.closing_packs, round(f.stock_value_usd, 2) stock_value
            FROM inv.fact_inventory_snapshot f JOIN inv.dim_warehouse w USING (warehouse_sk)
            JOIN mart.dim_medicine m USING (medicine_sk) JOIN inv.dim_batch b USING (batch_sk)
            WHERE f.snapshot_date_key = {LAST_DAY_F} AND f.days_to_expiry <= 90 ORDER BY f.days_to_expiry"""),
    # ------------------------------------------------------------ C: FEFO compliance
    dict(name="IC1_fefo_score_by_warehouse", widget="FEFO compliance score per warehouse (WMS vs strict)",
         dashboard="IER C FEFO Compliance",
         baseline="""
            SELECT w.warehouse_name, count(*) picks,
                   round(100.0 * count(*) FILTER (WHERE p.fefo_compliance_flag = 'Y') / count(*), 2) fefo_wms_pct
            FROM inv.fact_inventory_snapshot f JOIN inv.dim_warehouse w USING (warehouse_sk)
            JOIN inv.dim_inventory_profile p USING (profile_sk)
            WHERE f.picked_packs > 0 GROUP BY 1 ORDER BY fefo_wms_pct""",
         optimized="""
            SELECT warehouse_id, sum(pick_lot_days) picks,
                   round(100.0 * sum(flag_compliant_lot_days) / sum(pick_lot_days), 2) fefo_wms_pct,
                   round(100.0 - 100.0 * sum(strict_violation_lot_days) / sum(pick_lot_days), 2) fefo_strict_pct
            FROM inv.agg_fefo_monthly GROUP BY 1 ORDER BY fefo_strict_pct"""),
    dict(name="IC2_fefo_monthly_trend", widget="FEFO score trend by warehouse (monthly)",
         dashboard="IER C FEFO Compliance",
         optimized="""
            SELECT month_start, warehouse_id, fefo_wms_score_pct, fefo_strict_score_pct
            FROM inv.agg_fefo_monthly ORDER BY 1, 2"""),
    # ------------------------------------------------------------ OLAP on the other two facts
    dict(name="IO1_batch_cycle_time", widget="Order-to-release cycle time & yield by plant (accumulating snapshot)",
         dashboard="IER OLAP",
         baseline="""
            SELECT p.plant_name, count(*) orders, round(avg(f.order_to_release_days), 1) order_to_release_days,
                   round(avg(f.yield_pct), 2) yield_pct, sum(f.released_packs) released_packs
            FROM inv.fact_production_batch f JOIN inv.dim_plant p USING (plant_sk) GROUP BY ROLLUP (1) ORDER BY 1"""),
    dict(name="IO2_inbound_lead_time", widget="Inbound replenishment lead time by warehouse x carrier (CUBE)",
         dashboard="IER OLAP",
         baseline="""
            SELECT w.warehouse_id, c.carrier_name, count(*) lines, round(avg(f.lead_time_days), 2) lead_time_days,
                   round(100.0 * avg(CASE WHEN f.otif_flag = 'Y' THEN 1 ELSE 0 END), 1) otif_pct
            FROM inv.fact_inbound_shipment f JOIN inv.dim_warehouse w USING (warehouse_sk)
            JOIN inv.dim_carrier c USING (carrier_sk) GROUP BY CUBE (1, 2) ORDER BY 1, 2"""),
    dict(name="IO3_lot_genealogy", widget="Lot genealogy drill-across: batch -> shipment -> warehouse lot",
         dashboard="IER OLAP",
         baseline="""
            SELECT b.production_batch_id, pl.plant_name, s.shipment_id, w.warehouse_id, count(DISTINCT f.warehouse_lot_id) lots,
                   max(f.closing_packs) peak_lot_stock
            FROM inv.dim_batch b
            JOIN inv.fact_production_batch pb USING (batch_sk) JOIN inv.dim_plant pl ON pl.plant_sk = pb.plant_sk
            JOIN inv.fact_inbound_shipment s ON s.batch_sk = b.batch_sk
            JOIN inv.fact_inventory_snapshot f ON f.inbound_shipment_id = s.shipment_id AND f.batch_sk = b.batch_sk
            JOIN inv.dim_warehouse w ON w.warehouse_sk = f.warehouse_sk
            GROUP BY ALL ORDER BY lots DESC LIMIT 50"""),
]
