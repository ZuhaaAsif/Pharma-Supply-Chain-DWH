"""
Central configuration for the SDI (Sales & Demand Intelligence) pipeline.

Everything that depends on the environment (paths, connection strings) is read
from environment variables so the same code runs inside docker-compose and on a
laptop. Everything that depends on the SOURCE DATA (file names, keys, date
columns) lives in SOURCES below - change it here if the files ever change.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

# ----------------------------------------------------------------------------- paths
PROJECT_ROOT = Path(os.getenv("SDI_PROJECT_ROOT", Path(__file__).resolve().parents[1]))
DATA_DIR = Path(os.getenv("SDI_DATA_DIR", PROJECT_ROOT / "data"))
RAW_DIR = DATA_DIR / "raw"                 # original instructor dataset (refresh 0)
LANDING_DIR = DATA_DIR / "landing"         # watched by the file watcher (bronze drop zone)
PROCESSED_DIR = DATA_DIR / "processed"     # archive of ingested files
STREAM_QUEUE_DIR = DATA_DIR / "stream_queue"  # IoT events waiting to be replayed as a stream
OVERSAMPLED_DIR = DATA_DIR / "oversampled"  # every generated refresh is also kept here
WAREHOUSE_DIR = DATA_DIR / "warehouse"     # DuckDB mart + parquet gold exports
DUCKDB_PATH = Path(os.getenv("SDI_DUCKDB_PATH", WAREHOUSE_DIR / "sdi_mart.duckdb"))

# ----------------------------------------------------------------------------- connections
PG_DSN = os.getenv("SDI_PG_DSN", "postgresql://pharma:pharma@localhost:5432/pharma_dwh")
INGEST_API_URL = os.getenv("SDI_INGEST_API_URL", "http://localhost:8000")
# "api" -> Airflow tasks call the FastAPI ingestion service over HTTP (default, as required)
# "inprocess" -> call the same functions directly (unit tests / no API running)
INGEST_MODE = os.getenv("SDI_INGEST_MODE", "api")
# how long an Airflow task waits for one file load (the 218 MB sales file took ~26 min on a swapping 8 GB laptop)
INGEST_HTTP_TIMEOUT_S = int(os.getenv("SDI_INGEST_HTTP_TIMEOUT_S", "3600"))

# ----------------------------------------------------------------------------- sources
@dataclass(frozen=True)
class Source:
    file: str                 # CSV file name
    table: str                # short table name used in ods./staging.
    domain: str               # business domain label for dashboards
    pk: tuple[str, ...]       # natural primary key
    event_date: str | None    # column that places a row in time (date coverage / refresh windows)
    in_sdi_mart: bool = False
    medicine_fk: bool = True  # has MedicineID -> validate against master
    positive_cols: tuple[str, ...] = field(default_factory=tuple)  # must be > 0
    date_cols: tuple[str, ...] = field(default_factory=tuple)      # must parse as date


SOURCES: dict[str, Source] = {
    "master": Source("01_master_data.csv", "master", "Master Data", ("MedicineID",), "EffectiveFromDate",
                     in_sdi_mart=True, medicine_fk=False,
                     positive_cols=("WholesalePriceUSD", "RecommendedRetailPriceUSD", "UnitManufacturingCostUSD"),
                     date_cols=("EffectiveFromDate",)),
    "manufacturing": Source("02_manufacturing_data.csv", "manufacturing", "Manufacturing", ("ManufacturingOrderID",),
                            "ActualCompletionDate", date_cols=("OrderDate", "ActualCompletionDate", "ExpiryDate")),
    "delivery": Source("03_manufacturer_delivery_data.csv", "delivery", "Manufacturer Delivery",
                       ("ShipmentID", "ShipmentLineNumber"), "DispatchDate",
                       positive_cols=("ShippedQuantityPacks",), date_cols=("DispatchDate", "ActualDeliveryDate")),
    "warehouse": Source("04_warehouse_data.csv", "warehouse", "Warehouse", ("InventorySnapshotID",), "SnapshotDate",
                        date_cols=("SnapshotDate", "BatchExpiryDate")),
    "sales": Source("05_pharmacy_sales_data.csv", "sales", "Pharmacy Sales", ("SalesTransactionID",), "SalesDate",
                    in_sdi_mart=True,
                    positive_cols=("UnitRetailPriceUSD", "QuantitySoldPacks", "GrossSalesAmountUSD"),
                    date_cols=("SalesDate",)),
    "hospital_demand": Source("06_hospital_demand_data.csv", "hospital_demand", "Hospital Demand",
                              ("HospitalDemandRecordID",), "DemandMonth", in_sdi_mart=True,
                              positive_cols=("ForecastDemandPacks",), date_cols=("DemandMonth",)),
    "iot": Source("07_iot_streaming_data.csv", "iot", "IoT Telemetry", ("SensorReadingID",), "EventTimestampUTC",
                  date_cols=("EventTimestampUTC",)),
}
FILE_TO_SOURCE = {s.file: k for k, s in SOURCES.items()}

# ----------------------------------------------------------------------------- refresh plan
# Base data covers 2023-01 .. 2025-12. Each refresh appends one new calendar quarter.
#   Phase 1 (SDI mart)        : refresh 1 = 2026Q1, refresh 2 = 2026Q2
#   Phase 2 (Inventory mart)  : its base load is everything through 2026Q2; refresh 3 = 2026Q3, refresh 4 = 2026Q4
REFRESHES = {
    1: {"label": "refresh_01_2026Q1", "start": "2026-01-01", "end": "2026-03-31"},
    2: {"label": "refresh_02_2026Q2", "start": "2026-04-01", "end": "2026-06-30"},
    3: {"label": "refresh_03_2026Q3", "start": "2026-07-01", "end": "2026-09-30"},
    4: {"label": "refresh_04_2026Q4", "start": "2026-10-01", "end": "2026-12-31"},
    # Phase 3 (Traceability & Cold-Chain): the two refreshes of the traceability mart
    5: {"label": "refresh_05_2027Q1", "start": "2027-01-01", "end": "2027-03-31"},
    6: {"label": "refresh_06_2027Q2", "start": "2027-04-01", "end": "2027-06-30"},
    # Phase 4 (fact constellation): the constellation + 360-degree dashboard are refreshed twice
    7: {"label": "refresh_07_2027Q3", "start": "2027-07-01", "end": "2027-09-30"},
    8: {"label": "refresh_08_2027Q4", "start": "2027-10-01", "end": "2027-12-31"},
}
PHASE2_FIRST_REFRESH = 3   # Phase-2 refresh number = refresh id - 2  (refresh 3 -> Phase-2 refresh 1)
PHASE3_FIRST_REFRESH = 5   # Phase-3 refresh number = refresh id - 4  (refresh 5 -> Phase-3 refresh 1)
PHASE4_FIRST_REFRESH = 7   # Phase-4 plan number = refresh id - 6  (refresh 7 = 2027Q3 -> plan 1, refresh 8 = 2027Q4 -> plan 2)
IOT_TRAJECTORY_FROM_REFRESH = 5  # from this refresh on, IoT is resampled as whole device trajectories (see generator)
MALFORMED_RATE = float(os.getenv("SDI_MALFORMED_RATE", "0.003"))  # injected bad rows to exercise validation
RANDOM_SEED = int(os.getenv("SDI_SEED", "42"))

# streaming simulation
STREAM_MICROBATCH_SIZE = int(os.getenv("SDI_STREAM_MICROBATCH", "500"))
STREAM_MAX_EVENTS = int(os.getenv("SDI_STREAM_MAX_EVENTS", "0"))  # 0 = replay whole queue file

# Phase 3 - cold-chain telemetry micro-batches (trc_telemetry_microbatch, every 2 minutes)
TRC_MICROBATCH_ROWS = int(os.getenv("TRC_MICROBATCH_ROWS", "20000"))   # readings per micro-batch
TRC_MAX_MICROBATCHES = int(os.getenv("TRC_MAX_MICROBATCHES", "5"))     # per DAG run (bounded run time < 2 min)
TRC_LIVE_WINDOW_HOURS = 48     # "live" heatmaps: the last 48 h before the newest processed reading


def ensure_dirs() -> None:
    for d in (RAW_DIR, LANDING_DIR, PROCESSED_DIR, STREAM_QUEUE_DIR, OVERSAMPLED_DIR, WAREHOUSE_DIR):
        d.mkdir(parents=True, exist_ok=True)
