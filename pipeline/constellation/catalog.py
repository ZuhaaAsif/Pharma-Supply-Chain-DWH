"""
Phase 4 analytical query catalog - multi-fact (constellation) queries behind the 360-degree dashboard.
Same contract as the SDI / IER / TRC catalogs, timed by pipeline.query.runner -> ops.query_log:

  baseline   answers the widget by DRILLING ACROSS the raw facts of the three marts at query time (each fact is
             aggregated to the common grain in a sub-query, then joined - the only correct way without a
             constellation table; it still scans 600k sales lines, 380k stock-days, 300k sensor readings)
  optimized  reads the pre-integrated constellation tables (con.fact_inventory_position_weekly,
             con.agg_enterprise_kpi_monthly, con.fact_replenishment_plan), which are built once per refresh

Multi-fact join optimisations used: (1) aggregate-then-join (no fan-out), (2) pre-integrated periodic snapshot at
the common grain, (3) conformed-key joins on integer surrogate keys, (4) monthly enterprise summary table,
(5) the plan is materialised per refresh, so the action board is a single-table filter.
"""

CATALOG = [
    dict(name="CA1_enterprise_kpi_trend", widget="360: enterprise KPI trend (sales, stock value, waste, OTIF, excursions)",
         dashboard="CON 360 Inventory Intelligence",
         baseline="""
            WITH s AS (SELECT date_trunc('month', d.full_date) m, sum(f.net_sales_usd) net, sum(f.quantity_packs) q
                       FROM mart.fact_sales f JOIN mart.dim_date d ON d.date_key = f.sale_date_key GROUP BY 1),
            k AS (SELECT date_trunc('month', snapshot_date) m, avg(v) stock_v FROM
                      (SELECT snapshot_date, sum(stock_value_usd) v FROM inv.agg_stock_daily GROUP BY 1) GROUP BY 1),
            i AS (SELECT date_trunc('month', d.full_date) m, 100.0 * avg(CASE WHEN f.otif_flag = 'Y' THEN 1 ELSE 0 END) otif
                  FROM inv.fact_inbound_shipment f JOIN mart.dim_date d ON d.date_key = f.delivery_date_key GROUP BY 1),
            x AS (SELECT date_trunc('month', CAST(r.event_ts AS DATE)) m,
                         count(DISTINCT r.excursion_id) FILTER (WHERE r.excursion_id IS NOT NULL) exc
                  FROM trc.fact_sensor_reading r GROUP BY 1)
            SELECT s.m, s.net, s.q, k.stock_v, i.otif, x.exc
            FROM s LEFT JOIN k USING (m) LEFT JOIN i USING (m) LEFT JOIN x USING (m) ORDER BY 1""",
         optimized="""
            SELECT month_start, net_sales_usd, demand_packs, avg_stock_value_usd, inbound_otif_pct, excursions
            FROM con.agg_enterprise_kpi_monthly ORDER BY 1"""),
    dict(name="CA2_warehouse_scorecard", widget="360: warehouse scorecard, last 13 weeks (demand, stock, waste, cold chain)",
         dashboard="CON 360 Inventory Intelligence",
         baseline="""
            WITH lo AS (SELECT max(snapshot_date) - INTERVAL 91 DAY d FROM inv.agg_stock_daily),
            s AS (SELECT f.source_warehouse_id warehouse_id, sum(f.net_sales_usd) net
                  FROM mart.fact_sales f JOIN mart.dim_date d ON d.date_key = f.sale_date_key, lo
                  WHERE d.full_date > lo.d GROUP BY 1),
            k AS (SELECT a.warehouse_id, sum(a.shipped_packs) outb, sum(a.expired_packs + a.damaged_packs) waste,
                         100.0 * count(*) FILTER (WHERE a.stock_status = 'Stockout')
                               / nullif(count(*) FILTER (WHERE a.stock_status NOT IN ('Inactive', 'On hold')), 0) so_pct
                  FROM inv.agg_stock_daily a, lo WHERE a.snapshot_date > lo.d GROUP BY 1),
            x AS (SELECT w.warehouse_id, sum(r.interval_min) FILTER (WHERE r.temp_breach) exc_min
                  FROM trc.fact_sensor_reading r JOIN inv.dim_warehouse w USING (warehouse_sk)
                  JOIN mart.dim_date d ON d.date_key = r.date_key, lo WHERE d.full_date > lo.d GROUP BY 1)
            SELECT k.warehouse_id, s.net, k.outb, k.waste, k.so_pct, x.exc_min
            FROM k LEFT JOIN s USING (warehouse_id) LEFT JOIN x USING (warehouse_id) ORDER BY 1""",
         optimized="""
            SELECT warehouse_id, sum(net_sales_usd) net, sum(outbound_packs) outb, sum(expired_packs + damaged_packs) waste,
                   100.0 * sum(stockout_days) / nullif(sum(7 * (availability_pct IS NOT NULL)::INT), 0) so_pct,
                   sum(excursion_minutes) exc_min
            FROM con.fact_inventory_position_weekly
            WHERE week_start > (SELECT max(week_start) FROM con.fact_inventory_position_weekly) - INTERVAL 91 DAY
            GROUP BY 1 ORDER BY 1"""),
    dict(name="CA3_cold_chain_value_at_risk", widget="360: stock value vs cold-chain exposure by warehouse x medicine",
         dashboard="CON 360 Inventory Intelligence",
         baseline="""
            WITH k AS (SELECT warehouse_id, medicine_id, arg_max(stock_value_usd, snapshot_date) v
                       FROM inv.agg_stock_daily GROUP BY ALL),
            e AS (SELECT w.warehouse_id, m.medicine_id, sum(e.value_exposed_usd) vx, count(*) n
                  FROM trc.fact_excursion_event e JOIN inv.dim_warehouse w ON w.warehouse_sk = e.warehouse_sk
                  JOIN mart.dim_medicine m ON m.medicine_sk = e.medicine_sk GROUP BY ALL)
            SELECT k.warehouse_id, k.medicine_id, k.v, e.vx, e.n FROM k JOIN e USING (warehouse_id, medicine_id)
            ORDER BY e.vx DESC LIMIT 25""",
         optimized="""
            SELECT warehouse_id, medicine_id, arg_max(eow_stock_value_usd, week_start) v, sum(value_exposed_usd) vx,
                   sum(excursions) n
            FROM con.fact_inventory_position_weekly WHERE excursions > 0 GROUP BY ALL ORDER BY vx DESC LIMIT 25"""),
    dict(name="CA4_action_board", widget="360: replenishment action board (latest plan, priority order)",
         dashboard="CON 360 Inventory Intelligence",
         optimized="""
            SELECT warehouse_id, medicine_id, generic_name, action, priority, order_packs, transfer_from_warehouse,
                   transfer_packs, forecast_waste_value_usd, margin_at_risk_usd, reason
            FROM con.fact_replenishment_plan
            WHERE plan_label = (SELECT plan_label FROM con.etl_load_log ORDER BY loaded_at DESC LIMIT 1)
              AND action <> 'OK' ORDER BY priority, margin_at_risk_usd DESC, forecast_waste_value_usd DESC"""),
    dict(name="CA5_supply_demand_balance", widget="360: weekly supply vs demand vs stock (enterprise)",
         dashboard="CON 360 Inventory Intelligence",
         baseline="""
            WITH o AS (SELECT date_trunc('week', snapshot_date) wk, sum(shipped_packs) outb, sum(received_packs) rcv
                       FROM inv.agg_stock_daily GROUP BY 1),
            st AS (SELECT date_trunc('week', snapshot_date) wk, arg_max(v, snapshot_date) eow FROM
                       (SELECT snapshot_date, sum(available_packs) v FROM inv.agg_stock_daily GROUP BY 1) GROUP BY 1),
            s AS (SELECT date_trunc('week', d.full_date) wk, sum(f.quantity_packs) q
                  FROM mart.fact_sales f JOIN mart.dim_date d ON d.date_key = f.sale_date_key GROUP BY 1),
            p AS (SELECT date_trunc('week', d.full_date) wk, sum(f.released_packs) rel
                  FROM inv.fact_production_batch f JOIN mart.dim_date d ON d.date_key = f.release_date_key GROUP BY 1)
            SELECT o.wk, o.outb, o.rcv, st.eow, s.q, p.rel
            FROM o LEFT JOIN st USING (wk) LEFT JOIN s USING (wk) LEFT JOIN p USING (wk) ORDER BY 1""",
         optimized="""
            SELECT week_start, sum(outbound_packs), sum(receipts_packs), sum(eow_available_packs), sum(demand_packs)
            FROM con.fact_inventory_position_weekly GROUP BY 1 ORDER BY 1"""),
]
