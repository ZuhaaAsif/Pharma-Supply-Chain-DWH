-- =====================================================================
-- Phase 4 BI serving layer (Postgres schema `bi_con`) - Enterprise Fact Constellation / 360-degree dashboard
-- Same pattern as bi / bi_inv / bi_trc: DuckDB keeps a single writer (Airflow); after every constellation build the
-- master_constellation DAG publishes these small gold tables in ONE transaction.
-- Plus ops.sla_event: SLA / deadline monitoring for every DAG of the enterprise workflow.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS bi_con;

CREATE TABLE IF NOT EXISTS bi_con.position_weekly (
    week_start date, warehouse_id text, warehouse_name text, medicine_id text, generic_name text,
    therapeutic_class text, cold_chain boolean,
    outbound_packs bigint, demand_packs bigint, net_sales_usd double precision, gross_margin_usd double precision,
    receipts_packs bigint, inbound_lines bigint, inbound_otif_lines bigint,
    eow_available_packs bigint, eow_stock_value_usd double precision, eow_exp_30_value_usd double precision,
    eow_exp_90_value_usd double precision, expired_packs bigint, damaged_packs bigint, waste_value_usd double precision,
    stockout_days integer, below_safety_days integer, overstock_days integer,
    excursions integer, excursion_minutes double precision, packs_exposed bigint, value_exposed_usd double precision,
    rejected_inbound_packs bigint, days_of_cover double precision, availability_pct double precision);
CREATE INDEX IF NOT EXISTS ix_bi_con_pos_week ON bi_con.position_weekly (week_start);
CREATE INDEX IF NOT EXISTS ix_bi_con_pos_wh ON bi_con.position_weekly (warehouse_id, week_start);

CREATE TABLE IF NOT EXISTS bi_con.replenishment_plan (        -- every plan (one per refresh) - history kept
    plan_no integer, plan_label text, plan_date date, warehouse_id text, warehouse_name text, medicine_id text,
    generic_name text, therapeutic_class text, cold_chain boolean, abc_class text, service_level_pct double precision,
    demand_per_day double precision, demand_sd_per_day double precision, sales_trend_index double precision,
    hospital_trend_index double precision, demand_signal_index double precision, lead_time_days double precision,
    lead_time_sd_days double precision, review_days integer, safety_stock_packs double precision,
    reorder_point_packs double precision, order_up_to_packs double precision, available_packs bigint,
    forecast_waste_packs bigint, forecast_waste_value_usd double precision, qa_hold_packs bigint, usable_packs bigint,
    in_transit_packs bigint, inventory_position_packs bigint, days_of_cover double precision, surplus_packs bigint,
    order_packs bigint, order_value_usd double precision, margin_at_risk_usd double precision,
    transfer_from_warehouse text, transfer_packs bigint, action text, priority integer, reason text);
CREATE INDEX IF NOT EXISTS ix_bi_con_plan_no ON bi_con.replenishment_plan (plan_no);

CREATE TABLE IF NOT EXISTS bi_con.lot_expiry_forecast (       -- latest plan only
    plan_label text, plan_date date, warehouse_id text, medicine_id text, generic_name text, warehouse_lot_id text,
    expiry_date date, days_to_expiry integer, available_packs bigint, sellable_before_expiry bigint,
    forecast_waste_packs bigint, forecast_waste_value_usd double precision);

CREATE TABLE IF NOT EXISTS bi_con.kpi_monthly (               -- con.agg_enterprise_kpi_monthly
    month_start date PRIMARY KEY, demand_packs bigint, net_sales_usd double precision, gross_margin_usd double precision,
    gross_margin_pct double precision, hospital_forecast_packs bigint, hospital_consumed_packs bigint,
    hospital_unfulfilled_packs bigint, hospital_fill_rate_pct double precision, avg_stock_value_usd double precision,
    inventory_turns_annualised double precision, days_of_inventory double precision, stockout_rate_pct double precision,
    overstock_value_usd double precision, waste_value_usd double precision, exp_90_value_usd double precision,
    fefo_strict_pct double precision, inbound_otif_pct double precision, freight_cost_usd double precision,
    excursions integer, cold_chain_value_exposed_usd double precision, shipments_reject_candidate integer,
    released_packs bigint, production_yield_pct double precision);

CREATE TABLE IF NOT EXISTS bi_con.refresh_log (
    plan_no integer PRIMARY KEY,                -- Phase 4: 0 = base (all history through 2027Q2), 1 = 2027Q3, 2 = 2027Q4
    plan_label text, plan_date date, published_at timestamptz NOT NULL DEFAULT now(),
    position_rows bigint, plan_rows bigint, publish_seconds double precision, dag_run_id text);

CREATE TABLE IF NOT EXISTS bi_con.kpi_history (               -- headline KPIs frozen per plan (refresh-over-refresh)
    plan_no integer, plan_label text, plan_date date, kpi text, value double precision, PRIMARY KEY (plan_no, kpi));

-- ---------------------------------------------------------------- SLA / deadline monitoring (all DAGs)
CREATE TABLE IF NOT EXISTS ops.sla_event (
    id bigserial PRIMARY KEY, recorded_at timestamptz NOT NULL DEFAULT now(),
    dag_id text, dag_run_id text, task_id text,
    kind text,              -- DEADLINE_MISSED (Airflow deadline alert) | TASK_SLA_BREACH | TASK_RETRY | RUN_OK
    target_seconds double precision, actual_seconds double precision, details jsonb);
CREATE INDEX IF NOT EXISTS ix_sla_event_time ON ops.sla_event (recorded_at);
