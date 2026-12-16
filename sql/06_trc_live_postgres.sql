-- =====================================================================
-- Phase 3 - Traceability & Cold-Chain: SPEED LAYER (Postgres schema `trc_live`)
-- Written every 2 minutes by the trc_telemetry_microbatch DAG, read directly by the live Grafana heatmaps.
-- The DuckDB traceability mart (schema `trc`, batch layer) is rebuilt from these tables + staging, so the
-- range-validation / exposure logic exists exactly once (pipeline/traceability/stream.py).
--
--   limits            dynamic validation range per logger (zone -> strictest medicine stocked there,
--                     shipment -> strictest medicine on the shipment's lines, fallback: device payload)
--   device_state      per-logger stream state carried between micro-batches (last reading, open excursion)
--   reading_check     every validated reading with the range applied, deviation and DWH breach decision
--   hourly_exposure   device x clock-hour thermal exposure (upserted, additive measures + MKT accumulator)
--   excursion_event   one row per excursion episode (open -> closed), accumulating
--   watermark         last staging.stg_iot._stg_id processed
-- ops.trc_microbatch_log : one row per micro-batch (rows, latency, breaches, disagreements) -> DE dashboard
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS trc_live;

CREATE TABLE IF NOT EXISTS trc_live.limits (
    device_id        text PRIMARY KEY,
    asset_type       text,               -- WarehouseZone | Shipment
    warehouse_id     text,
    storage_zone_id  text,
    shipment_id      text,
    binding_medicine_id text,            -- the medicine whose limit is binding (strictest)
    medicines        integer,            -- medicines considered
    temp_min_c       double precision,
    temp_max_c       double precision,
    max_humidity_pct double precision,
    limit_source     text,               -- 'Medicine master (strictest stocked SKU)' | '... (strictest shipment line)' | 'Device payload (fallback)'
    refreshed_at     timestamptz DEFAULT now());

CREATE TABLE IF NOT EXISTS trc_live.device_state (
    device_id        text PRIMARY KEY,
    last_event_ts    timestamptz,
    last_temp_c      double precision,
    open_excursion_id bigint,            -- NULL when no excursion is open
    readings_seen    bigint DEFAULT 0,
    updated_at       timestamptz DEFAULT now());

CREATE TABLE IF NOT EXISTS trc_live.reading_check (
    stg_id           bigint PRIMARY KEY,
    sensor_reading_id text,
    device_id        text,
    asset_type       text,
    warehouse_id     text,
    storage_zone_id  text,
    shipment_id      text,
    event_ts         timestamptz,
    ingest_ts        timestamptz,
    processed_at     timestamptz,
    temperature_c    double precision,
    humidity_pct     double precision,
    door_open        boolean,
    shock_g          double precision,
    battery_pct      double precision,
    reading_quality  text,
    late_arrival     boolean,
    temp_min_c       double precision,
    temp_max_c       double precision,
    max_humidity_pct double precision,
    limit_source     text,
    temp_dev_c       double precision,   -- degrees OUTSIDE the band (0 inside)
    interval_min     double precision,   -- minutes this reading represents (gap to previous reading, capped)
    dwh_temp_breach  boolean,
    dwh_hum_breach   boolean,
    src_temp_breach  boolean,
    src_hum_breach   boolean,
    validation       text,               -- Agree | Missed by device | Device false alarm | Suspect reading
    out_of_order     boolean,
    excursion_id     bigint,
    batch_label      text,
    microbatch_id    bigint);
CREATE INDEX IF NOT EXISTS ix_trc_rc_dev_ts ON trc_live.reading_check (device_id, event_ts);
CREATE INDEX IF NOT EXISTS ix_trc_rc_ship ON trc_live.reading_check (shipment_id) WHERE shipment_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_trc_rc_ts ON trc_live.reading_check (event_ts);

CREATE TABLE IF NOT EXISTS trc_live.hourly_exposure (
    device_id        text,
    hour_start       timestamptz,
    asset_type       text,
    warehouse_id     text,
    storage_zone_id  text,
    shipment_id      text,
    readings         integer,
    valid_readings   integer,
    temp_sum         double precision,
    temp_min_c       double precision,
    temp_max_c       double precision,
    hum_sum          double precision,
    hum_max_pct      double precision,
    temp_breach_readings integer,
    hum_breach_readings  integer,
    excursion_minutes    double precision,   -- sum of interval_min of breach readings
    degree_minutes       double precision,   -- sum of temp_dev_c x interval_min (thermal dose outside the band)
    max_dev_c            double precision,
    mkt_acc              double precision,   -- sum of exp(-dH/(R*T)) -> mean kinetic temperature
    door_open_readings   integer,
    max_shock_g          double precision,
    limit_min_c          double precision,
    limit_max_c          double precision,
    updated_at           timestamptz DEFAULT now(),
    PRIMARY KEY (device_id, hour_start));
CREATE INDEX IF NOT EXISTS ix_trc_he_hour ON trc_live.hourly_exposure (hour_start);

CREATE TABLE IF NOT EXISTS trc_live.excursion_event (
    excursion_id     bigserial PRIMARY KEY,
    device_id        text,
    asset_type       text,
    warehouse_id     text,
    storage_zone_id  text,
    shipment_id      text,
    excursion_type   text,               -- Temperature high | Temperature low | Humidity
    start_ts         timestamptz,
    end_ts           timestamptz,        -- first in-range reading after the episode (NULL while open)
    last_breach_ts   timestamptz,
    status           text,               -- Open | Closed
    readings         integer,
    duration_min     double precision,
    peak_dev         double precision,   -- degC (temperature) or %RH points (humidity) beyond the limit
    peak_value       double precision,
    limit_value      double precision,
    severity         text,               -- Critical | Major | Minor
    detected_at      timestamptz,        -- micro-batch that opened it
    detection_latency_s double precision,-- detected_at - (ingestion time of the first breach reading), replay clock
    first_microbatch bigint,
    batch_label      text);
CREATE INDEX IF NOT EXISTS ix_trc_ex_dev ON trc_live.excursion_event (device_id, start_ts);

CREATE TABLE IF NOT EXISTS trc_live.watermark (
    stream text PRIMARY KEY, last_stg_id bigint NOT NULL DEFAULT 0, updated_at timestamptz DEFAULT now());
INSERT INTO trc_live.watermark (stream, last_stg_id) VALUES ('stg_iot', 0) ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS ops.trc_microbatch_log (
    microbatch_id    bigserial PRIMARY KEY,
    dag_run_id       text,
    started_at       timestamptz,
    finished_at      timestamptz,
    from_stg_id      bigint,
    to_stg_id        bigint,
    readings         integer,
    devices          integer,
    batch_labels     text,
    min_event_ts     timestamptz,
    max_event_ts     timestamptz,
    temp_breaches    integer,
    hum_breaches     integer,
    suspect_readings integer,
    out_of_order     integer,
    missed_by_device integer,            -- DWH range check says breach, device flag said N
    device_false_alarms integer,         -- device flagged a breach the medicine limit does not support
    excursions_opened integer,
    excursions_closed integer,
    hours_upserted   integer,
    processing_s     double precision,
    rows_per_s       double precision,
    staging_lag_s    double precision,   -- processed_at - staging load time of the newest row (pipeline freshness)
    backlog_rows     bigint);            -- rows still waiting after this micro-batch
