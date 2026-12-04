-- =====================================================================
-- Phase 2 BI serving layer (Postgres schema `bi_inv`) - Inventory, Expiry & Replenishment
-- Same pattern as Phase 1 (`bi`): DuckDB keeps a single writer (Airflow), so after every inventory-mart refresh
-- the ier_bi_refresh DAG publishes the small gold tables the Grafana dashboards need, in ONE transaction.
--   snapshot tables : replaced atomically on every publish
--   history tables  : append-only, one set of rows per publish (refresh-over-refresh comparison)
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS bi_inv;

-- warehouse x medicine x day, with replenishment metrics (from inv.agg_stock_daily; 'Inactive' pair-days omitted)
CREATE TABLE IF NOT EXISTS bi_inv.stock_daily (
    snapshot_date date, warehouse_id text, warehouse_name text, census_region text,
    medicine_id text, generic_name text, therapeutic_class text, disease_category text, cold_chain_flag text,
    lots integer, closing_packs bigint, available_packs bigint, quarantine_packs bigint, received_packs bigint,
    shipped_packs bigint, damaged_packs bigint, expired_packs bigint,
    exp_30_packs bigint, exp_60_packs bigint, exp_90_packs bigint,
    stock_value_usd double precision, exp_30_value_usd double precision, exp_60_value_usd double precision,
    exp_90_value_usd double precision, avg_daily_outbound double precision, days_of_cover double precision,
    safety_stock_packs double precision, reorder_point_packs double precision, max_stock_packs double precision,
    stock_status text, pick_lots integer, fefo_flag_violations integer, fefo_strict_violations integer);
CREATE INDEX IF NOT EXISTS ix_bi_inv_stock_date ON bi_inv.stock_daily (snapshot_date);
CREATE INDEX IF NOT EXISTS ix_bi_inv_stock_wh ON bi_inv.stock_daily (warehouse_id, snapshot_date);

-- every lot with stock on the latest snapshot day (near-expiry risk matrix + drill-through)
CREATE TABLE IF NOT EXISTS bi_inv.expiry_lots (
    as_of date, warehouse_lot_id text, warehouse_id text, warehouse_name text, zone_type text,
    medicine_id text, generic_name text, therapeutic_class text, cold_chain_flag text,
    production_batch_id text, plant_name text, expiry_date date, days_to_expiry integer, band_label text,
    band_sort integer, risk_level text, closing_packs bigint, available_packs bigint, stock_value_usd double precision,
    below_min_shelf_life boolean);                                     -- can no longer be shipped to customers

CREATE TABLE IF NOT EXISTS bi_inv.fefo_monthly (                       -- from inv.agg_fefo_monthly
    month_start date, warehouse_id text, warehouse_name text, pick_lot_days bigint, picked_packs bigint,
    flag_compliant_lot_days bigint, strict_violation_lot_days bigint,
    fefo_wms_score_pct double precision, fefo_strict_score_pct double precision);

CREATE TABLE IF NOT EXISTS bi_inv.inbound_monthly (                    -- replenishment inflow (fact_inbound_shipment)
    month_start date, warehouse_id text, warehouse_name text, carrier_name text, transport_mode text,
    lines bigint, shipped_packs bigint, received_packs bigint, damaged_packs bigint,
    avg_lead_time_days double precision, otif_pct double precision);

-- ---------------------------------------------------------------- history (append-only)
CREATE TABLE IF NOT EXISTS bi_inv.refresh_log (
    refresh_no        integer PRIMARY KEY,                     -- Phase 2: 0 = base load, 1 = 2026Q3, 2 = 2026Q4
    published_at      timestamptz NOT NULL DEFAULT now(),
    batch_labels      text,
    latest_label      text,
    data_from         date,                                    -- first snapshot day the newest batch added
    data_through      date,                                    -- last snapshot day in the mart
    snapshot_rows     bigint,
    shipment_rows     bigint,
    production_rows   bigint,
    stock_daily_rows  bigint,
    publish_seconds   double precision,
    dag_run_id        text);

CREATE TABLE IF NOT EXISTS bi_inv.kpi_history (                -- headline KPIs frozen at every publish
    refresh_no integer, latest_label text, published_at timestamptz, kpi text, segment text, value double precision,
    PRIMARY KEY (refresh_no, kpi, segment));
