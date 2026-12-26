"""Shared bits for the SDI DAGs (kept out of the DAG files to keep them declarative)."""
from __future__ import annotations

import json
import os
import sys
from datetime import timedelta
from pathlib import Path

# make the `pipeline` package importable when the repo is mounted next to dags/
_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from airflow.sdk import Asset  # noqa: E402

LANDING_ASSET = Asset("sdi://landing_zone")        # emitted when the generator drops batch files
STREAM_ASSET = Asset("sdi://stream_queue")         # emitted when IoT events are queued for streaming
MART_ASSET = Asset("sdi://sdi_mart")               # emitted after the mart is refreshed -> schedules sdi_bi_refresh
BI_ASSET = Asset("sdi://bi_serving_layer")         # emitted after the BI serving layer (Postgres bi.*) is republished
# Phase 2 - Inventory, Expiry & Replenishment
INV_MART_ASSET = Asset("ier://inventory_mart")     # emitted after the inv mart + its query layer are refreshed
INV_BI_ASSET = Asset("ier://bi_inv_serving_layer") # emitted after Postgres bi_inv.* is republished
# Phase 3 - End-to-End Traceability & Cold-Chain Performance
TRC_LIVE_ASSET = Asset("trc://telemetry_speed_layer")  # emitted when the micro-batches have caught up with staging
TRC_MART_ASSET = Asset("trc://traceability_mart")      # emitted after the trc mart + its query layer are refreshed
TRC_BI_ASSET = Asset("trc://bi_trc_serving_layer")     # emitted after Postgres bi_trc.* is republished
# Phase 4 - Enterprise Fact Constellation
CON_ASSET = Asset("con://fact_constellation")          # emitted after con.* is rebuilt + reconciled
CON_BI_ASSET = Asset("con://bi_con_serving_layer")     # emitted after Postgres bi_con.* (360-degree dashboard) is published
DUCKDB_POOL = "duckdb_mart"   # size-1 pool: DuckDB allows one writer process, so mart tasks are serialised

from pipeline.orchestration.sla import RETRY_POLICY, deadline_for, on_retry  # noqa: E402,F401

# Phase 4: one retry policy for every DAG (3 retries, exponential back-off 20 s -> 5 min cap) and every retry
# logged to ops.sla_event; each DAG also declares an Airflow 3 deadline alert via deadline_for(dag_id)
DEFAULT_ARGS = {
    "owner": "sdi-team",
    **RETRY_POLICY,
    "on_retry_callback": on_retry,
    "execution_timeout": timedelta(minutes=90),   # slow laptops: the 218 MB sales load alone took ~26 min
}


def record_task(dag_id: str, run_id: str, label: str, task: str, status: str, details: dict, started=None) -> None:
    from pipeline.db import pg_exec
    pg_exec("""INSERT INTO ops.pipeline_run (dag_id, dag_run_id, batch_label, task, started_at, finished_at, status, details)
               VALUES (%s,%s,%s,%s,coalesce(%s, now()),now(),%s,%s)""",
            (dag_id, run_id, label, task, started, status, json.dumps(details, default=str)))


def on_failure(context) -> None:
    ti = context["ti"]
    try:
        record_task(ti.dag_id, context["run_id"], "n/a", ti.task_id, "FAILED", {"exception": str(context.get("exception"))})
    except Exception:
        pass
