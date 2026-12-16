-- =====================================================================
-- Phase 3 BI serving layer (Postgres schema `bi_trc`) - Traceability & Cold-Chain Performance
-- Same pattern as Phases 1-2: DuckDB keeps a single writer (Airflow); after every traceability-mart refresh the
-- trc_bi_refresh DAG republishes the small gold tables the Grafana dashboards need, in ONE transaction.
-- The LIVE heatmaps read the speed layer (trc_live.hourly_exposure / excursion_event) joined to
-- bi_trc.device_directory, so they move every 2 minutes; everything else moves once per refresh.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS bi_trc;

CREATE TABLE IF NOT EXISTS bi_trc.device_directory (      -- who / where every logger is (labels for the heatmaps)
    device_id text PRIMARY KEY, asset_type text, device_label text, warehouse_id text, warehouse_name text,
    storage_zone_id text, zone_type text, vehicle_id text, carrier_name text, transport_mode text, refrigerated boolean,
    shipment_id text, limit_min_c double precision, limit_max_c double precision, max_humidity_pct double precision,
    limit_source text, binding_medicine_id text, binding_generic_name text);

CREATE TABLE IF NOT EXISTS bi_trc.zone_daily (             -- trc.agg_zone_daily + names
    day date, warehouse_id text, warehouse_name text, storage_zone_id text, zone_type text, readings bigint,
    avg_temp_c double precision, min_temp_c double precision, max_temp_c double precision,
    max_humidity_pct double precision, max_dev_c double precision, excursion_minutes double precision,
    degree_minutes double precision, mkt_c double precision, excursion_hours integer,
    limit_min_c double precision, limit_max_c double precision);
CREATE INDEX IF NOT EXISTS ix_bi_trc_zone_day ON bi_trc.zone_daily (day);

CREATE TABLE IF NOT EXISTS bi_trc.vehicle_trips (          -- one row per shipment that carried a logger
    shipment_id text, vehicle_id text, carrier_name text, transport_mode text, refrigerated boolean,
    dispatch_date date, delivery_date date, plant_name text, warehouse_id text, warehouse_name text, medicines text,
    cold_chain_required boolean, lines integer, shipped_packs bigint, goods_value_usd double precision,
    telemetry_readings integer, telemetry_coverage_pct double precision, min_temp_c double precision,
    max_temp_c double precision, mkt_c double precision, excursion_minutes double precision, excursions integer,
    max_severity text, cold_chain_status text, otif boolean, freight_cost_usd double precision);
CREATE INDEX IF NOT EXISTS ix_bi_trc_trip_disp ON bi_trc.vehicle_trips (dispatch_date);

CREATE TABLE IF NOT EXISTS bi_trc.excursions (             -- every excursion episode, with its context
    excursion_id bigint PRIMARY KEY, asset_type text, excursion_type text, severity text, status text,
    location_label text, warehouse_id text, storage_zone_id text, vehicle_id text, carrier_name text, shipment_id text,
    medicine text, start_ts timestamptz, end_ts timestamptz, duration_min double precision, readings integer,
    peak_dev double precision, peak_value double precision, limit_value double precision, packs_exposed bigint,
    value_exposed_usd double precision, detection_latency_s double precision, batch_label text);
CREATE INDEX IF NOT EXISTS ix_bi_trc_exc_start ON bi_trc.excursions (start_ts);

CREATE TABLE IF NOT EXISTS bi_trc.carrier_monthly (        -- trc.agg_carrier_monthly
    month_start date, carrier_id text, carrier_name text, transport_mode text, shipments bigint, lines bigint,
    shipped_packs bigint, received_packs bigint, damaged_packs bigint, on_time_lines bigint, in_full_lines bigint,
    otif_lines bigint, otif_pct double precision, on_time_pct double precision, in_full_pct double precision,
    freight_cost_usd double precision, freight_per_pack_usd double precision, freight_per_mile_usd double precision,
    freight_per_1k_pack_miles_usd double precision, avg_transit_hours double precision, avg_delay_days double precision,
    excursion_shipments bigint, monitored_shipments bigint, excursion_rate_pct double precision);

CREATE TABLE IF NOT EXISTS bi_trc.shipment_lines (         -- line-level drill-through (OTIF failures, freight outliers)
    shipment_id text, shipment_line_number integer, production_batch_id text, generic_name text, plant_name text,
    warehouse_id text, carrier_name text, transport_mode text, dispatch_date date, promised_date date,
    delivery_date date, delay_days integer, shipped_packs bigint, received_packs bigint, damaged_packs bigint,
    short_packs bigint, on_time boolean, in_full boolean, otif boolean, freight_cost_usd double precision,
    freight_per_pack_usd double precision, distance_miles double precision, exception_reason text,
    cold_chain_status text);
CREATE INDEX IF NOT EXISTS ix_bi_trc_lines_disp ON bi_trc.shipment_lines (dispatch_date);

-- ---------------------------------------------------------------- history (append-only)
CREATE TABLE IF NOT EXISTS bi_trc.refresh_log (
    refresh_no        integer PRIMARY KEY,                     -- Phase 3: 0 = base load, 1 = 2027Q1, 2 = 2027Q2
    published_at      timestamptz NOT NULL DEFAULT now(),
    batch_labels      text,
    latest_label      text,
    data_from         date,                                    -- first day the newest batch added
    data_through      date,                                    -- last reading day in the mart
    reading_rows      bigint,
    hourly_rows       bigint,
    excursion_rows    bigint,
    shipment_lines    bigint,
    publish_seconds   double precision,
    dag_run_id        text);

CREATE TABLE IF NOT EXISTS bi_trc.kpi_history (
    refresh_no integer, latest_label text, published_at timestamptz, kpi text, segment text, value double precision,
    PRIMARY KEY (refresh_no, kpi, segment));
