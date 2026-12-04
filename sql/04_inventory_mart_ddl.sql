-- =====================================================================
-- Phase 2 - Inventory, Expiry & Replenishment (IER) data mart  (DuckDB, schema `inv`)
-- Lives in the same DuckDB file as the SDI mart so the CONFORMED dimensions are shared, not copied:
--   mart.dim_date      role-playing: snapshot / expiry / order / start / completion / release / dispatch /
--                      promised / delivery date
--   mart.dim_medicine  SCD-2 (prices) - point-in-time lookup by the fact's own date; enriched here with the
--                      replenishment parameters of the master file (Type-1 columns, see transform.py)
-- Three fact tables of the three classic types:
--   fact_inventory_snapshot  PERIODIC SNAPSHOT  lot x day   (grain of 04_warehouse_data) - semi-additive stock levels
--   fact_production_batch    ACCUMULATING SNAPSHOT  one row per manufacturing order, 6 milestone dates
--   fact_inbound_shipment    TRANSACTION  one row per shipment line (plant -> regional warehouse)
-- Other DWH techniques
--   SCD-1           : dim_warehouse, dim_storage_zone, dim_plant, dim_carrier, dim_batch (overwrite)
--   Inferred member : a lot can reference a batch that has not arrived in 02_manufacturing yet -> an inferred
--                     dim_batch row is created (is_inferred = TRUE) and completed when the batch arrives
--   Junk dimension  : dim_inventory_profile (status / activity / 4 Y-N flags)
--   Band dimension  : dim_shelf_life_band (Expired, 0-30, 31-60, 61-90, 91-180, 181-365, >365 days)
--   Degenerate dims : inventory_snapshot_id, warehouse_lot_id, inbound_shipment_id, manufacturing_order_id,
--                     shipment_id, sscc18
--   Partitioning    : fact_inventory_snapshot is appended in SnapshotDate order and carries snapshot_month,
--                     so DuckDB zone maps prune by date; the gold export is hive-partitioned by year/month
--   Aggregates      : agg_stock_daily (warehouse x medicine x day, dense, with replenishment metrics),
--                     agg_fefo_monthly (warehouse x month FEFO score)
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS inv;
CREATE SEQUENCE IF NOT EXISTS inv.seq_warehouse START 1;
CREATE SEQUENCE IF NOT EXISTS inv.seq_zone START 1;
CREATE SEQUENCE IF NOT EXISTS inv.seq_plant START 1;
CREATE SEQUENCE IF NOT EXISTS inv.seq_carrier START 1;
CREATE SEQUENCE IF NOT EXISTS inv.seq_batch START 1;
CREATE SEQUENCE IF NOT EXISTS inv.seq_profile START 1;

CREATE TABLE IF NOT EXISTS inv.dim_warehouse (
    warehouse_sk INTEGER PRIMARY KEY, warehouse_id VARCHAR UNIQUE, warehouse_gln VARCHAR, warehouse_name VARCHAR,
    city VARCHAR, state VARCHAR, census_region VARCHAR, total_capacity_packs BIGINT,
    cold_zones INTEGER, ambient_zones INTEGER, updated_batch VARCHAR);

CREATE TABLE IF NOT EXISTS inv.dim_storage_zone (
    zone_sk INTEGER PRIMARY KEY, storage_zone_id VARCHAR UNIQUE, warehouse_id VARCHAR, warehouse_sk INTEGER,
    storage_condition VARCHAR, zone_type VARCHAR);                     -- zone_type: Cold chain (2-8 C) | Ambient

CREATE TABLE IF NOT EXISTS inv.dim_plant (
    plant_sk INTEGER PRIMARY KEY, plant_id VARCHAR UNIQUE, plant_gln VARCHAR, plant_name VARCHAR);

CREATE TABLE IF NOT EXISTS inv.dim_carrier (
    carrier_sk INTEGER PRIMARY KEY, carrier_id VARCHAR UNIQUE, carrier_name VARCHAR, transport_mode VARCHAR,
    cold_chain_capable BOOLEAN);

CREATE TABLE IF NOT EXISTS inv.dim_batch (                             -- production batch = lot genealogy root
    batch_sk INTEGER PRIMARY KEY, production_batch_id VARCHAR UNIQUE, manufacturing_order_id VARCHAR,
    medicine_id VARCHAR, plant_id VARCHAR, batch_status VARCHAR, quality_test_status VARCHAR,
    release_date DATE, expiry_date DATE, shelf_life_days INTEGER, deviation_flag VARCHAR, deviation_category VARCHAR,
    is_inferred BOOLEAN, updated_batch VARCHAR);

CREATE TABLE IF NOT EXISTS inv.dim_inventory_profile (                 -- junk dimension
    profile_sk INTEGER PRIMARY KEY, inventory_status VARCHAR, activity_status VARCHAR, stockout_flag VARCHAR,
    near_expiry_flag VARCHAR, fefo_compliance_flag VARCHAR, cycle_count_flag VARCHAR, profile_hash VARCHAR UNIQUE);

CREATE TABLE IF NOT EXISTS inv.dim_shelf_life_band (                   -- static band dimension
    band_sk INTEGER PRIMARY KEY, band_label VARCHAR, min_days INTEGER, max_days INTEGER, risk_level VARCHAR);

-- ------------------------------------------------------------------ facts
CREATE TABLE IF NOT EXISTS inv.fact_inventory_snapshot (                -- periodic snapshot, lot x day
    inventory_snapshot_id VARCHAR,                                      -- degenerate
    snapshot_date_key INTEGER, expiry_date_key INTEGER,                 -- role-playing dim_date
    medicine_sk INTEGER, warehouse_sk INTEGER, zone_sk INTEGER, batch_sk INTEGER, profile_sk INTEGER, band_sk INTEGER,
    warehouse_lot_id VARCHAR, inbound_shipment_id VARCHAR,              -- degenerate
    opening_packs INTEGER, received_packs INTEGER, putaway_packs INTEGER, quarantine_packs INTEGER,
    available_packs INTEGER, reserved_packs INTEGER, picked_packs INTEGER, shipped_packs INTEGER,
    transfer_in_packs INTEGER, transfer_out_packs INTEGER, damaged_packs INTEGER, expired_packs INTEGER,
    adjustment_packs INTEGER, closing_packs INTEGER,                    -- stock levels are SEMI-additive (not over time)
    cycle_count_variance_packs INTEGER, bin_capacity_packs INTEGER,
    days_to_expiry INTEGER, remaining_shelf_life_pct DOUBLE,            -- non-additive
    dock_to_stock_hours DOUBLE, picking_accuracy_pct DOUBLE,            -- non-additive
    unit_cost_usd DOUBLE, wholesale_price_usd DOUBLE,                   -- point-in-time (SCD-2 version on the day)
    stock_value_usd DOUBLE,                                             -- closing_packs x wholesale price
    snapshot_month DATE,                                                -- partition key
    batch_label VARCHAR, loaded_at TIMESTAMP DEFAULT current_timestamp);

CREATE TABLE IF NOT EXISTS inv.fact_production_batch (                  -- accumulating snapshot, 1 row per order
    manufacturing_order_id VARCHAR,                                     -- degenerate
    batch_sk INTEGER, medicine_sk INTEGER, plant_sk INTEGER,
    order_date_key INTEGER, planned_start_date_key INTEGER, actual_start_date_key INTEGER,
    planned_completion_date_key INTEGER, actual_completion_date_key INTEGER, release_date_key INTEGER,
    expiry_date_key INTEGER,
    planned_packs INTEGER, actual_packs INTEGER, rejected_packs INTEGER, released_packs INTEGER, yield_pct DOUBLE,
    setup_hours DOUBLE, run_hours DOUBLE, downtime_hours DOUBLE, delay_days INTEGER,
    order_to_release_days INTEGER, completion_slip_days INTEGER,       -- milestone lags
    labor_cost_usd DOUBLE, material_cost_usd DOUBLE, overhead_cost_usd DOUBLE, total_cost_usd DOUBLE,
    cost_per_released_pack_usd DOUBLE,
    demand_signal VARCHAR, planning_run_type VARCHAR, priority VARCHAR, delay_reason VARCHAR,
    batch_label VARCHAR, loaded_at TIMESTAMP DEFAULT current_timestamp);

CREATE TABLE IF NOT EXISTS inv.fact_inbound_shipment (                  -- transaction, 1 row per shipment line
    shipment_id VARCHAR, shipment_line_number INTEGER, sscc18 VARCHAR,  -- degenerate
    batch_sk INTEGER, medicine_sk INTEGER, plant_sk INTEGER, warehouse_sk INTEGER, carrier_sk INTEGER,
    dispatch_date_key INTEGER, promised_date_key INTEGER, delivery_date_key INTEGER,
    shipped_packs INTEGER, received_packs INTEGER, damaged_packs INTEGER, short_packs INTEGER,
    distance_miles INTEGER, transit_hours INTEGER, lead_time_days INTEGER, delivery_delay_days INTEGER,
    freight_cost_usd DOUBLE, freight_cost_per_pack_usd DOUBLE,
    on_time_flag VARCHAR, in_full_flag VARCHAR, otif_flag VARCHAR, temperature_excursion_flag VARCHAR,
    cold_chain_required_flag VARCHAR,
    batch_label VARCHAR, loaded_at TIMESTAMP DEFAULT current_timestamp);

-- ------------------------------------------------------------------ aggregates (rebuilt by transform.py)
CREATE TABLE IF NOT EXISTS inv.agg_stock_daily (                        -- warehouse x medicine x day (dense)
    snapshot_date DATE, warehouse_id VARCHAR, medicine_id VARCHAR,
    lots INTEGER, closing_packs BIGINT, available_packs BIGINT, quarantine_packs BIGINT, reserved_packs BIGINT,
    received_packs BIGINT, shipped_packs BIGINT, picked_packs BIGINT, damaged_packs BIGINT, expired_packs BIGINT,
    exp_30_packs BIGINT, exp_60_packs BIGINT, exp_90_packs BIGINT,                -- packs expiring in 0-30 / 31-60 / 61-90 days
    stock_value_usd DOUBLE, exp_30_value_usd DOUBLE, exp_60_value_usd DOUBLE, exp_90_value_usd DOUBLE,
    avg_daily_outbound DOUBLE,                                          -- trailing 28-day mean of shipped packs
    days_of_cover DOUBLE, safety_stock_packs DOUBLE, reorder_point_packs DOUBLE, max_stock_packs DOUBLE,
    stock_status VARCHAR,                    -- Stockout | Below safety | Reorder | Healthy | Overstock | On hold | Inactive
    pick_lots INTEGER, fefo_flag_violations INTEGER, fefo_strict_violations INTEGER);

CREATE TABLE IF NOT EXISTS inv.agg_fefo_monthly (                       -- warehouse x month FEFO compliance
    month_start DATE, warehouse_id VARCHAR, pick_lot_days BIGINT, picked_packs BIGINT,
    flag_compliant_lot_days BIGINT, flag_compliant_packs BIGINT, strict_violation_lot_days BIGINT,
    fefo_wms_score_pct DOUBLE, fefo_strict_score_pct DOUBLE);

CREATE TABLE IF NOT EXISTS inv.etl_watermark (source_key VARCHAR PRIMARY KEY, last_stg_id BIGINT, updated_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS inv.etl_partition_log (                      -- one row per SnapshotDate month loaded
    loaded_at TIMESTAMP DEFAULT current_timestamp, snapshot_month DATE, batch_labels VARCHAR, rows_loaded BIGINT,
    duration_s DOUBLE);
CREATE TABLE IF NOT EXISTS inv.etl_load_log (
    loaded_at TIMESTAMP DEFAULT current_timestamp, step VARCHAR, batch_labels VARCHAR, rows_in BIGINT,
    rows_out BIGINT, duration_s DOUBLE);
