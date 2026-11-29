-- =====================================================================
-- BI serving layer (Postgres schema `bi`) - Milestone 2
-- DuckDB is the OLAP engine but allows ONE writer process (the Airflow mart tasks). BI tools must
-- never hold a lock on it, so after every mart refresh Airflow publishes the gold tables the
-- dashboards need into this read-only Postgres schema (a "serving" / platinum layer).
--   snapshot tables : replaced atomically on every publish (one transaction -> no half-loaded view)
--   history tables  : append-only, one row per publish -> lets the dashboards show refresh-over-refresh
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS bi;

-- ---------------------------------------------------------------- snapshot (replaced each publish)
CREATE TABLE IF NOT EXISTS bi.sales_monthly (                  -- from mart.agg_sales_monthly
    month_start date, year_month text, medicine_id text, generic_name text, disease_category text,
    therapeutic_class text, cold_chain_flag text, channel_group text, pharmacy_type text, census_region text,
    txn_count bigint, quantity_packs bigint, gross_sales_usd double precision, discount_usd double precision,
    net_sales_usd double precision, cogs_usd double precision, gross_margin_usd double precision,
    returned_packs bigint, batch_label text);
CREATE INDEX IF NOT EXISTS ix_bi_sales_month ON bi.sales_monthly (month_start);

CREATE TABLE IF NOT EXISTS bi.hospital_monthly (               -- from mart.agg_hospital_monthly
    month_start date, year_month text, hospital_id text, hospital_name text, hospital_type text,
    bed_size_band text, census_region text, medicine_id text, generic_name text, disease_category text,
    therapeutic_class text, cold_chain_flag text, forecast_packs bigint, consumed_packs bigint,
    requested_packs bigint, received_packs bigint, unfulfilled_packs bigint, stockout_days bigint,
    emergency_request_packs bigint, wastage_packs bigint, batch_label text);
CREATE INDEX IF NOT EXISTS ix_bi_hosp_month ON bi.hospital_monthly (month_start);

CREATE TABLE IF NOT EXISTS bi.medicine (                       -- current SCD-2 version of every SKU
    medicine_id text PRIMARY KEY, generic_name text, brand_name text, disease_category text,
    therapeutic_class text, cold_chain_flag text, retail_price_usd double precision,
    wholesale_price_usd double precision, unit_mfg_cost_usd double precision, price_version integer);

-- ---------------------------------------------------------------- history (append-only)
CREATE TABLE IF NOT EXISTS bi.refresh_log (
    refresh_no        integer PRIMARY KEY,                     -- 0 = base load, 1, 2, ...
    published_at      timestamptz NOT NULL DEFAULT now(),
    batch_labels      text,                                    -- labels present in the mart at publish time
    latest_label      text,
    data_from         date,                                    -- first month the newest batch added
    data_through      date,                                    -- last sale date in the mart
    fact_sales_rows   bigint,
    fact_hospital_rows bigint,
    sales_monthly_rows bigint,
    hospital_monthly_rows bigint,
    publish_seconds   double precision,
    dag_run_id        text);

CREATE TABLE IF NOT EXISTS bi.kpi_history (                    -- headline KPIs frozen at every publish
    refresh_no integer, latest_label text, published_at timestamptz, kpi text, segment text, value double precision,
    PRIMARY KEY (refresh_no, kpi, segment));

CREATE TABLE IF NOT EXISTS bi.top_movers_history (             -- top/bottom 10 frozen at every publish
    refresh_no integer, latest_label text, window_from date, window_to date, tier text, rank_no integer,
    medicine_id text, generic_name text, therapeutic_class text, units bigint,
    PRIMARY KEY (refresh_no, tier, rank_no));

-- BI-side query metrics: Grafana's own widget queries, sampled from pg_stat_statements
CREATE TABLE IF NOT EXISTS ops.bi_query_stats (
    captured_at timestamptz DEFAULT now(), refresh_no integer, queryid bigint, query_text text,
    calls bigint, total_ms double precision, mean_ms double precision, max_ms double precision, rows_returned bigint);
