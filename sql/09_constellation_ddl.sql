-- =====================================================================
-- Phase 4 (bonus) - Enterprise Fact Constellation  (DuckDB, schema `con`)
-- The three marts already live in one DuckDB file and share CONFORMED dimensions:
--   mart.dim_date, mart.dim_medicine (SCD-2)            - all marts
--   inv.dim_warehouse, inv.dim_plant, inv.dim_carrier   - IER + TRC
-- so mart.fact_sales / fact_hospital_demand (SDI), inv.fact_inventory_snapshot / fact_inbound_shipment /
-- fact_production_batch (IER) and trc.fact_excursion_event / fact_shipment_traceability (TRC) form ONE fact
-- constellation. Schema `con` adds the integrated (drill-across) facts that answer the inventory question
-- "what should each warehouse order, move, mark down or hold - today?":
--
--   fact_inventory_position_weekly  PERIODIC SNAPSHOT  warehouse x medicine x ISO week
--        demand (SDI sales out of the warehouse) + supply (IER receipts) + stock & expiry (IER snapshot) +
--        cold-chain exposure (TRC excursions + rejected inbound) at one common grain.
--        Built drill-across: every fact is first aggregated to the common grain, THEN joined - joining the
--        raw facts would fan out (lot-days x sales lines x readings) and double count.
--   fact_replenishment_plan         one row per warehouse x medicine per plan (as-of date / refresh label):
--        demand rate + variability, replenishment lead time (production order->release + transit, mean and
--        std from the facts), safety stock, reorder point, order-up-to level, usable stock (minus forecast
--        expiry waste and cold-chain QA hold), in-transit, inventory position, the recommended ACTION and
--        quantity, and an inter-warehouse transfer suggestion.  History is kept: one plan per refresh.
--   fact_lot_expiry_forecast        lot x plan: FEFO sell-down simulation - packs that will expire unsold.
--   agg_enterprise_kpi_monthly      enterprise KPIs per month (360-degree dashboard), all four domains.
--   kpi_refresh_history             headline KPIs per refresh (the "refreshed twice" evidence).
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS con;

CREATE TABLE IF NOT EXISTS con.fact_inventory_position_weekly (
    week_start DATE, week_date_key INTEGER, warehouse_sk INTEGER, medicine_sk INTEGER,   -- conformed dims
    warehouse_id VARCHAR, medicine_id VARCHAR,
    -- demand: warehouse outbound (IER) = replenishment demand; downstream sales (SDI, a sample of consumption)
    outbound_packs BIGINT,
    demand_packs BIGINT, demand_txns BIGINT, net_sales_usd DOUBLE, gross_margin_usd DOUBLE,
    hospital_share_pct DOUBLE,
    -- supply (IER)
    receipts_packs BIGINT, inbound_lines BIGINT, inbound_otif_lines BIGINT,
    -- stock (IER periodic snapshot: end-of-week values, semi-additive)
    eow_available_packs BIGINT, eow_closing_packs BIGINT, eow_stock_value_usd DOUBLE,
    eow_exp_30_value_usd DOUBLE, eow_exp_90_value_usd DOUBLE, avg_available_packs DOUBLE,
    expired_packs BIGINT, damaged_packs BIGINT, waste_value_usd DOUBLE,
    stockout_days INTEGER, below_safety_days INTEGER, overstock_days INTEGER,
    -- cold chain (TRC)
    excursions INTEGER, excursion_minutes DOUBLE, packs_exposed BIGINT, value_exposed_usd DOUBLE,
    rejected_inbound_packs BIGINT,
    -- derived
    days_of_cover DOUBLE, availability_pct DOUBLE,      -- % of the weeks days with stock available
    PRIMARY KEY (week_start, warehouse_id, medicine_id));

CREATE TABLE IF NOT EXISTS con.fact_replenishment_plan (
    plan_date DATE, plan_label VARCHAR, warehouse_sk INTEGER, medicine_sk INTEGER,
    warehouse_id VARCHAR, medicine_id VARCHAR, generic_name VARCHAR, therapeutic_class VARCHAR, cold_chain BOOLEAN,
    abc_class VARCHAR,                                   -- A/B/C by trailing-12-week net sales (enterprise)
    service_level_pct DOUBLE, z DOUBLE,                  -- target per ABC class
    demand_per_day DOUBLE, demand_sd_per_day DOUBLE,     -- forecast daily outbound (trailing 8 weeks x demand signal)
    sales_trend_index DOUBLE,                            -- SDI: downstream sales, last 8 weeks vs same weeks last year
    hospital_trend_index DOUBLE,                         -- SDI: hospital demand-trend index, latest 3 months
    demand_signal_index DOUBLE,                          -- blend of the two by hospital share, clipped 0.80-1.30
    lead_time_days DOUBLE, lead_time_sd_days DOUBLE,     -- production order->release + plant->warehouse transit
    review_days INTEGER,
    safety_stock_packs DOUBLE, reorder_point_packs DOUBLE, order_up_to_packs DOUBLE,
    available_packs BIGINT, forecast_waste_packs BIGINT, forecast_waste_value_usd DOUBLE,
    qa_hold_packs BIGINT, usable_packs BIGINT, in_transit_packs BIGINT, inventory_position_packs BIGINT,
    days_of_cover DOUBLE, surplus_packs BIGINT,
    order_packs BIGINT, order_value_usd DOUBLE,
    margin_at_risk_usd DOUBLE,                           -- gross margin lost if nothing arrives within the lead time
    transfer_from_warehouse VARCHAR, transfer_packs BIGINT,
    action VARCHAR,      -- QA hold | Expedite | Transfer in | Order now | Markdown / transfer out | Reduce | OK
    priority TINYINT,    -- 1 (act today) .. 5 (no action)
    reason VARCHAR,
    PRIMARY KEY (plan_label, warehouse_id, medicine_id));

CREATE TABLE IF NOT EXISTS con.fact_lot_expiry_forecast (
    plan_label VARCHAR, plan_date DATE, warehouse_id VARCHAR, medicine_id VARCHAR, warehouse_lot_id VARCHAR,
    expiry_date DATE, days_to_expiry INTEGER, available_packs BIGINT, packs_ahead_in_fefo BIGINT,
    sellable_before_expiry BIGINT, forecast_waste_packs BIGINT, unit_value_usd DOUBLE, forecast_waste_value_usd DOUBLE);

CREATE TABLE IF NOT EXISTS con.agg_enterprise_kpi_monthly (
    month_start DATE PRIMARY KEY,
    demand_packs BIGINT, net_sales_usd DOUBLE, gross_margin_usd DOUBLE, gross_margin_pct DOUBLE,
    hospital_forecast_packs BIGINT, hospital_consumed_packs BIGINT, hospital_unfulfilled_packs BIGINT,
    hospital_fill_rate_pct DOUBLE,
    avg_stock_value_usd DOUBLE, inventory_turns_annualised DOUBLE,   -- outbound value x 12 / avg stock value
    days_of_inventory DOUBLE,
    stockout_rate_pct DOUBLE,          -- % of active warehouse x SKU days with no available stock
    overstock_value_usd DOUBLE,        -- month-end value of SKU-warehouses in Overstock
    waste_value_usd DOUBLE,            -- expired + damaged
    exp_90_value_usd DOUBLE,           -- month-end value expiring within 90 days
    fefo_strict_pct DOUBLE,
    inbound_otif_pct DOUBLE, freight_cost_usd DOUBLE,
    excursions INTEGER, cold_chain_value_exposed_usd DOUBLE, shipments_reject_candidate INTEGER,
    released_packs BIGINT, production_yield_pct DOUBLE);

CREATE TABLE IF NOT EXISTS con.kpi_refresh_history (
    plan_label VARCHAR, plan_date DATE, computed_at TIMESTAMP DEFAULT current_timestamp,
    kpi VARCHAR, value DOUBLE, PRIMARY KEY (plan_label, kpi));

CREATE TABLE IF NOT EXISTS con.etl_load_log (
    loaded_at TIMESTAMP DEFAULT current_timestamp, step VARCHAR, plan_label VARCHAR, rows_out BIGINT, duration_s DOUBLE);
