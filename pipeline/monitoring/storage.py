"""Storage & staging metrics: row counts, footprint (MB) and date-coverage span per table/layer."""
from __future__ import annotations

import logging
import os

from pipeline import config
from pipeline.db import duck, pg, pg_insert_many
from pipeline.ingestion.ddl import ods_table, q, stg_table

log = logging.getLogger(__name__)
MART_TABLES = {"fact_sales": ("Pharmacy Sales", "sale_date_key"),
               "fact_hospital_demand": ("Hospital Demand", "month_date_key"),
               "agg_sales_monthly": ("Pharmacy Sales", None), "agg_hospital_monthly": ("Hospital Demand", None),
               "dim_medicine": ("Master Data", None), "dim_pharmacy": ("Pharmacy Sales", None),
               "dim_hospital": ("Hospital Demand", None), "dim_location": ("Conformed", None),
               "dim_channel": ("Pharmacy Sales", None), "dim_sales_profile": ("Pharmacy Sales", None),
               "dim_demand_profile": ("Hospital Demand", None), "dim_date": ("Conformed", None)}
INV_TABLES = {"fact_inventory_snapshot": ("Warehouse", "snapshot_date_key"),          # Phase 2 mart (schema inv)
              "fact_inbound_shipment": ("Manufacturer Delivery", "dispatch_date_key"),
              "fact_production_batch": ("Manufacturing", "order_date_key"),
              "agg_stock_daily": ("Warehouse", None), "agg_fefo_monthly": ("Warehouse", None),
              "dim_warehouse": ("Warehouse", None), "dim_storage_zone": ("Warehouse", None),
              "dim_batch": ("Manufacturing", None), "dim_plant": ("Manufacturing", None),
              "dim_carrier": ("Manufacturer Delivery", None), "dim_inventory_profile": ("Warehouse", None),
              "dim_shelf_life_band": ("Warehouse", None)}

TRC_TABLES = {"fact_sensor_reading": ("IoT Telemetry", "date_key"),                    # Phase 3 mart (schema trc)
              "fact_thermal_exposure_hourly": ("IoT Telemetry", "date_key"),
              "fact_excursion_event": ("IoT Telemetry", "start_date_key"),
              "fact_shipment_traceability": ("Manufacturer Delivery", "dispatch_date_key"),
              "agg_zone_daily": ("IoT Telemetry", None), "agg_carrier_monthly": ("Manufacturer Delivery", None),
              "dim_device": ("IoT Telemetry", None), "dim_vehicle": ("IoT Telemetry", None),
              "dim_reading_profile": ("IoT Telemetry", None), "dim_excursion_profile": ("IoT Telemetry", None),
              "dim_hour": ("Conformed", None)}
TRC_LIVE_TABLES = ("trc_live.reading_check", "trc_live.hourly_exposure", "trc_live.excursion_event",
                   "trc_live.limits", "trc_live.device_state")


def capture(batch_label: str) -> list[dict]:
    rows = []
    with pg() as c, c.cursor() as cur:
        for key, src in config.SOURCES.items():
            for layer, table in (("ods", ods_table(key)), ("staging", stg_table(key))):
                dcol = q(src.event_date)
                dexpr = f"ops.try_date({dcol})" if layer == "ods" else f"{dcol}::date"
                cur.execute(f"""SELECT count(*), pg_total_relation_size('{table}') / 1048576.0,
                                       min({dexpr}), max({dexpr}), count(DISTINCT date_trunc('month', {dexpr}))
                                FROM {table}""")
                n, mb, mn, mx, months = cur.fetchone()
                rows.append(dict(batch_label=batch_label, store="postgres", layer=layer, table_name=table,
                                 domain=src.domain, row_count=n, size_mb=float(mb), min_date=mn, max_date=mx,
                                 distinct_months=months))
        cur.execute("SELECT count(*) FROM information_schema.schemata WHERE schema_name = 'trc_live'")
        if cur.fetchone()[0]:                          # Phase 3 speed layer
            for table in TRC_LIVE_TABLES:
                cur.execute(f"SELECT count(*), pg_total_relation_size('{table}') / 1048576.0 FROM {table}")
                n, mb = cur.fetchone()
                rows.append(dict(batch_label=batch_label, store="postgres", layer="speed", table_name=table,
                                 domain="IoT Telemetry", row_count=n, size_mb=float(mb), min_date=None, max_date=None,
                                 distinct_months=None))
        cur.execute("SELECT pg_database_size(current_database()) / 1048576.0")
        rows.append(dict(batch_label=batch_label, store="postgres", layer="database", table_name="pharma_dwh (total)",
                         domain="All", row_count=None, size_mb=float(cur.fetchone()[0]), min_date=None, max_date=None,
                         distinct_months=None))
    with duck(read_only=True) as con:
        est = dict(con.execute("SELECT table_name, estimated_size FROM duckdb_tables() WHERE schema_name='mart'").fetchall())
        for t, (domain, dk) in MART_TABLES.items():
            n = con.execute(f"SELECT count(*) FROM mart.{t}").fetchone()[0]
            mn = mx = months = None
            if dk:
                mn, mx, months = con.execute(f"""SELECT min(d.full_date), max(d.full_date), count(DISTINCT d.year_month)
                                                FROM mart.{t} f JOIN mart.dim_date d ON d.date_key = f.{dk}""").fetchone()
            rows.append(dict(batch_label=batch_label, store="duckdb", layer="mart", table_name=f"mart.{t}", domain=domain,
                             row_count=n, size_mb=None, min_date=mn, max_date=mx, distinct_months=months))
        has_inv = con.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'inv'").fetchone()[0]
        for t, (domain, dk) in (INV_TABLES.items() if has_inv else ()):
            n = con.execute(f"SELECT count(*) FROM inv.{t}").fetchone()[0]
            mn = mx = months = None
            if dk:
                mn, mx, months = con.execute(f"""SELECT min(d.full_date), max(d.full_date), count(DISTINCT d.year_month)
                                                FROM inv.{t} f JOIN mart.dim_date d ON d.date_key = f.{dk}""").fetchone()
            rows.append(dict(batch_label=batch_label, store="duckdb", layer="mart", table_name=f"inv.{t}", domain=domain,
                             row_count=n, size_mb=None, min_date=mn, max_date=mx, distinct_months=months))
        has_trc = con.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'trc'").fetchone()[0]
        for t, (domain, dk) in (TRC_TABLES.items() if has_trc else ()):
            n = con.execute(f"SELECT count(*) FROM trc.{t}").fetchone()[0]
            mn = mx = months = None
            if dk:
                mn, mx, months = con.execute(f"""SELECT min(d.full_date), max(d.full_date), count(DISTINCT d.year_month)
                                                FROM trc.{t} f JOIN mart.dim_date d ON d.date_key = f.{dk}""").fetchone()
            rows.append(dict(batch_label=batch_label, store="duckdb", layer="mart", table_name=f"trc.{t}", domain=domain,
                             row_count=n, size_mb=None, min_date=mn, max_date=mx, distinct_months=months))
    rows.append(dict(batch_label=batch_label, store="duckdb", layer="database", table_name="sdi_mart.duckdb (file)",
                     domain="All", row_count=None, size_mb=os.path.getsize(config.DUCKDB_PATH) / 1048576.0,
                     min_date=None, max_date=None, distinct_months=None))
    pg_insert_many("ops.storage_snapshot", rows)
    log.info("storage snapshot: %s tables", len(rows))
    return rows
