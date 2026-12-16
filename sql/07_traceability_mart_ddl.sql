-- =====================================================================
-- Phase 3 - End-to-End Traceability & Cold-Chain Performance mart (DuckDB schema `trc`, gold / batch layer)
-- Same DuckDB file as the SDI (`mart`) and inventory (`inv`) marts -> CONFORMED dimensions are reused, not copied:
--   mart.dim_date (role-playing: reading date, dispatch / promised / delivery date), mart.dim_medicine (SCD2),
--   inv.dim_warehouse, inv.dim_storage_zone, inv.dim_carrier, inv.dim_plant, inv.dim_batch (lot genealogy root)
-- New dimensions:
--   dim_device         SCD1, one row per IoT logger (zone logger or transport logger)
--   dim_vehicle        derived conveyance: the dataset has no vehicle master, so every transport logger is taken
--                      to ride on one trailer / ULD for one shipment (vehicle_id = 'VEH-' || logger number);
--                      carrier + transport mode + refrigeration come from the shipment it travelled with
--   dim_hour           static 0-23 (day part) -> heatmaps by hour of day
--   dim_reading_profile junk: reading quality x door open x late arrival x validation outcome x device severity
--   dim_excursion_profile junk: excursion type x severity x status
-- Facts:
--   fact_sensor_reading          transaction, 1 row per validated reading (event_month partition, date-ordered)
--   fact_thermal_exposure_hourly periodic snapshot, logger x clock hour (additive exposure measures + MKT acc.)
--   fact_excursion_event         accumulating snapshot, 1 row per excursion episode (open -> closed)
--   fact_shipment_traceability   transaction, 1 row per shipment line: batch -> plant -> carrier/vehicle ->
--                                warehouse with OTIF, freight cost and the cold-chain verdict of its telemetry
-- Aggregates: agg_zone_daily, agg_vehicle_trip, agg_carrier_monthly
-- Unknown member: surrogate key -1 in every new dimension.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS trc;
CREATE SEQUENCE IF NOT EXISTS trc.seq_device START 1;
CREATE SEQUENCE IF NOT EXISTS trc.seq_vehicle START 1;
CREATE SEQUENCE IF NOT EXISTS trc.seq_reading_profile START 1;
CREATE SEQUENCE IF NOT EXISTS trc.seq_excursion_profile START 1;

CREATE TABLE IF NOT EXISTS trc.dim_device (
    device_sk INTEGER PRIMARY KEY, device_id VARCHAR UNIQUE, device_type VARCHAR, asset_type VARCHAR,
    source_stream VARCHAR, warehouse_sk INTEGER, zone_sk INTEGER, vehicle_sk INTEGER,
    limit_min_c DOUBLE, limit_max_c DOUBLE, limit_max_humidity_pct DOUBLE, limit_source VARCHAR,
    binding_medicine_id VARCHAR, first_reading_ts TIMESTAMPTZ, last_reading_ts TIMESTAMPTZ, updated_batch VARCHAR);

CREATE TABLE IF NOT EXISTS trc.dim_vehicle (
    vehicle_sk INTEGER PRIMARY KEY, vehicle_id VARCHAR UNIQUE, telematics_device_id VARCHAR, carrier_sk INTEGER,
    carrier_id VARCHAR, carrier_name VARCHAR, transport_mode VARCHAR, refrigerated BOOLEAN, shipment_id VARCHAR,
    updated_batch VARCHAR);

CREATE TABLE IF NOT EXISTS trc.dim_hour (
    hour_key TINYINT PRIMARY KEY, hour_label VARCHAR, day_part VARCHAR);

CREATE TABLE IF NOT EXISTS trc.dim_reading_profile (
    reading_profile_sk INTEGER PRIMARY KEY, reading_quality VARCHAR, door_open BOOLEAN, late_arrival BOOLEAN,
    validation VARCHAR, out_of_order BOOLEAN, profile_hash VARCHAR UNIQUE);

CREATE TABLE IF NOT EXISTS trc.dim_excursion_profile (
    excursion_profile_sk INTEGER PRIMARY KEY, excursion_type VARCHAR, severity VARCHAR, status VARCHAR,
    asset_type VARCHAR, profile_hash VARCHAR UNIQUE);

-- ------------------------------------------------------------------ facts
CREATE TABLE IF NOT EXISTS trc.fact_sensor_reading (
    sensor_reading_id VARCHAR, stg_id BIGINT,                           -- degenerate
    date_key INTEGER, hour_key TINYINT, device_sk INTEGER, vehicle_sk INTEGER, warehouse_sk INTEGER, zone_sk INTEGER,
    medicine_sk INTEGER,                                                -- binding (strictest) medicine of the logger
    reading_profile_sk INTEGER, shipment_id VARCHAR, excursion_id BIGINT,
    event_ts TIMESTAMPTZ, ingest_ts TIMESTAMPTZ, processed_at TIMESTAMPTZ,
    temperature_c DOUBLE, humidity_pct DOUBLE, shock_g DOUBLE, battery_pct DOUBLE,
    temp_min_c DOUBLE, temp_max_c DOUBLE, max_humidity_pct DOUBLE, temp_dev_c DOUBLE, interval_min DOUBLE,
    temp_breach BOOLEAN, humidity_breach BOOLEAN, event_month DATE, loaded_batch VARCHAR);

CREATE TABLE IF NOT EXISTS trc.fact_thermal_exposure_hourly (
    device_sk INTEGER, date_key INTEGER, hour_key TINYINT, hour_start TIMESTAMPTZ,
    warehouse_sk INTEGER, zone_sk INTEGER, vehicle_sk INTEGER, shipment_id VARCHAR,
    readings INTEGER, valid_readings INTEGER, avg_temp_c DOUBLE, min_temp_c DOUBLE, max_temp_c DOUBLE,
    avg_humidity_pct DOUBLE, max_humidity_pct DOUBLE, temp_breach_readings INTEGER, humidity_breach_readings INTEGER,
    excursion_minutes DOUBLE, degree_minutes DOUBLE, max_dev_c DOUBLE, mkt_acc DOUBLE, mkt_c DOUBLE,
    door_open_readings INTEGER, max_shock_g DOUBLE, limit_min_c DOUBLE, limit_max_c DOUBLE,
    exposure_status VARCHAR);                                           -- In range | Near limit | Excursion

CREATE TABLE IF NOT EXISTS trc.fact_excursion_event (
    excursion_id BIGINT PRIMARY KEY,                                    -- degenerate (speed-layer id)
    device_sk INTEGER, vehicle_sk INTEGER, warehouse_sk INTEGER, zone_sk INTEGER, medicine_sk INTEGER,
    excursion_profile_sk INTEGER, shipment_id VARCHAR,
    start_date_key INTEGER, end_date_key INTEGER,                       -- role-playing dim_date
    start_ts TIMESTAMPTZ, end_ts TIMESTAMPTZ, last_breach_ts TIMESTAMPTZ, detected_at TIMESTAMPTZ,
    readings INTEGER, duration_min DOUBLE, peak_dev DOUBLE, peak_value DOUBLE, limit_value DOUBLE,
    detection_latency_s DOUBLE, packs_exposed BIGINT, value_exposed_usd DOUBLE, loaded_batch VARCHAR);

CREATE TABLE IF NOT EXISTS trc.fact_shipment_traceability (
    shipment_id VARCHAR, shipment_line_number INTEGER, sscc18 VARCHAR, seal_number VARCHAR,   -- degenerate
    batch_sk INTEGER, medicine_sk INTEGER, plant_sk INTEGER, warehouse_sk INTEGER, carrier_sk INTEGER, vehicle_sk INTEGER,
    dispatch_date_key INTEGER, promised_date_key INTEGER, delivery_date_key INTEGER,         -- role-playing dim_date
    transport_mode VARCHAR, cold_chain_required BOOLEAN, monitoring_required BOOLEAN,
    shipped_packs INTEGER, received_packs INTEGER, damaged_packs INTEGER, short_packs INTEGER,
    distance_miles DOUBLE, transit_hours DOUBLE, delivery_delay_days INTEGER,
    freight_cost_usd DOUBLE, freight_cost_per_pack_usd DOUBLE, freight_cost_per_mile_usd DOUBLE,
    on_time BOOLEAN, in_full BOOLEAN, otif BOOLEAN, shipment_status VARCHAR, exception_reason VARCHAR,
    proof_of_delivery BOOLEAN, src_excursion_flag BOOLEAN,
    -- telemetry of the logger that travelled with the shipment (dispatch -> delivery window)
    telemetry_readings INTEGER, telemetry_hours DOUBLE, telemetry_coverage_pct DOUBLE,
    min_temp_c DOUBLE, max_temp_c DOUBLE, mkt_c DOUBLE, excursion_minutes DOUBLE, degree_minutes DOUBLE,
    excursions INTEGER, max_severity VARCHAR,
    cold_chain_status VARCHAR,           -- Intact | Excursion - QA review | Excursion - reject candidate | No telemetry
    batch_value_usd DOUBLE, loaded_batch VARCHAR,
    PRIMARY KEY (shipment_id, shipment_line_number));

-- ------------------------------------------------------------------ aggregates (rebuilt on every load)
CREATE TABLE IF NOT EXISTS trc.agg_zone_daily (
    day DATE, warehouse_id VARCHAR, storage_zone_id VARCHAR, zone_type VARCHAR, readings BIGINT,
    avg_temp_c DOUBLE, min_temp_c DOUBLE, max_temp_c DOUBLE, max_humidity_pct DOUBLE, max_dev_c DOUBLE,
    excursion_minutes DOUBLE, degree_minutes DOUBLE, mkt_c DOUBLE, excursion_hours INTEGER, limit_min_c DOUBLE,
    limit_max_c DOUBLE);

CREATE TABLE IF NOT EXISTS trc.agg_carrier_monthly (
    month_start DATE, carrier_id VARCHAR, carrier_name VARCHAR, transport_mode VARCHAR, shipments BIGINT, lines BIGINT,
    shipped_packs BIGINT, received_packs BIGINT, damaged_packs BIGINT, on_time_lines BIGINT, in_full_lines BIGINT,
    otif_lines BIGINT, otif_pct DOUBLE, on_time_pct DOUBLE, in_full_pct DOUBLE, freight_cost_usd DOUBLE,
    freight_per_pack_usd DOUBLE, freight_per_mile_usd DOUBLE, freight_per_1k_pack_miles_usd DOUBLE,
    avg_transit_hours DOUBLE, avg_delay_days DOUBLE, excursion_shipments BIGINT, monitored_shipments BIGINT,
    excursion_rate_pct DOUBLE);

CREATE TABLE IF NOT EXISTS trc.etl_watermark (source_key VARCHAR PRIMARY KEY, last_id BIGINT, last_ts TIMESTAMPTZ,
                                              updated_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS trc.etl_partition_log (
    loaded_at TIMESTAMP DEFAULT current_timestamp, event_month DATE, batch_labels VARCHAR, rows_loaded BIGINT,
    duration_s DOUBLE);
CREATE TABLE IF NOT EXISTS trc.etl_load_log (
    loaded_at TIMESTAMP DEFAULT current_timestamp, step VARCHAR, batch_labels VARCHAR, rows_in BIGINT,
    rows_out BIGINT, duration_s DOUBLE);
