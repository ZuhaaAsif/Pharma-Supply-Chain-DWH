"""
DAG 8 - trc_traceability_pipeline  (Phase 3: End-to-End Traceability & Cold-Chain Performance mart)

  wait_for_speed_layer         sensor (reschedule): micro-batches have caught up with staging.stg_iot
  check_new_trace_data         short-circuit: new validated readings in the speed layer or new shipment lines
                               in staging above the mart watermarks?
      -> build_traceability_mart   dims (device, derived vehicle, hour, junk profiles; conformed date / medicine /
                                   warehouse / zone / carrier / plant / batch), fact_sensor_reading (event-month
                                   partitions), hourly thermal exposure, excursion episodes (accumulating),
                                   shipment traceability with OTIF / freight / cold-chain verdict, aggregates
      -> reconcile_traceability    speed layer == batch layer and staging lines == fact lines, else the run fails
      -> run_traceability_query_layer   Phase 3 catalog, baseline vs optimized timings -> ops.query_log
                                        [emits TRC_MART_ASSET -> starts trc_bi_refresh]
      -> capture_storage_metrics -> pipeline_summary

Scheduled by data across marts: runs when BOTH the inventory mart (conformed batch / carrier / warehouse
dimensions, INV_MART_ASSET) AND the telemetry speed layer (TRC_LIVE_ASSET, micro-batches caught up) have new
data since its last run - i.e. once per refresh. Daily 03:00 UTC fallback (skips itself when nothing is new).
"""
from __future__ import annotations

from datetime import datetime

from airflow.sdk import PokeReturnValue, dag, task, get_current_context
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable

from sdi_common import (deadline_for, DEFAULT_ARGS, DUCKDB_POOL, INV_MART_ASSET, TRC_LIVE_ASSET, TRC_MART_ASSET, on_failure,
                        record_task)


@dag(
    dag_id="trc_traceability_pipeline",
    description="Phase 3: speed layer + staging -> Traceability & Cold-Chain mart -> query layer",
    schedule=AssetOrTimeSchedule(timetable=CronTriggerTimetable("0 3 * * *", timezone="UTC"),
                                 assets=(INV_MART_ASSET & TRC_LIVE_ASSET)),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    deadline=deadline_for("trc_traceability_pipeline"),
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "on_failure_callback": on_failure},
    tags=["trc", "phase-3", "dwh", "traceability", "cold-chain"],
)
def trc_traceability_pipeline():

    @task.sensor(poke_interval=30, timeout=3600, mode="reschedule")
    def wait_for_speed_layer() -> PokeReturnValue:
        """The run may be started by INV_MART_ASSET while new IoT readings are still being micro-batched: wait until
        every reading staged BEFORE this run started has been micro-batched. (Not "backlog = 0": while the stream DAG
        keeps adding readings the backlog is rarely exactly zero at the moment of a poke.)"""
        from pipeline.db import pg_fetch
        from pipeline.traceability.stream import ensure_schema
        ensure_schema()
        started = get_current_context()["dag_run"].start_date
        waiting = pg_fetch("""SELECT count(*) FROM staging.stg_iot s, trc_live.watermark w
                              WHERE w.stream = 'stg_iot' AND s._stg_id > w.last_stg_id AND s._validated_at <= %s""",
                           (started,))[0][0]
        print(f"readings staged before {started} and not yet micro-batched: {waiting}")
        return PokeReturnValue(is_done=waiting == 0, xcom_value={"waiting": waiting})

    @task.short_circuit(pool=DUCKDB_POOL)
    def check_new_trace_data() -> bool:
        from pipeline.db import duck, pg_fetch
        live = pg_fetch("""SELECT (SELECT coalesce(max(stg_id), 0) FROM trc_live.reading_check),
                                  (SELECT coalesce(max(_stg_id), 0) FROM staging.stg_delivery)""")[0]
        with duck(read_only=True) as con:
            has = con.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'trc' "
                              "AND table_name = 'etl_watermark'").fetchone()[0]
            marks = dict(con.execute("SELECT source_key, last_id FROM trc.etl_watermark").fetchall()) if has else {}
        new = {"readings": live[0] - (marks.get("reading_check") or 0),
               "shipment_lines": live[1] - (marks.get("delivery") or 0)}
        print("new rows above the mart watermarks:", new)
        return any(v > 0 for v in new.values())

    @task(pool=DUCKDB_POOL)
    def build_traceability_mart() -> dict:
        from pipeline.traceability.transform import load_traceability_mart
        return load_traceability_mart()

    @task(pool=DUCKDB_POOL)
    def reconcile_traceability(load: dict) -> dict:
        from pipeline.traceability.transform import reconcile
        return {**reconcile(), "batch_labels": load["batch_labels"]}

    @task(outlets=[TRC_MART_ASSET], pool=DUCKDB_POOL)
    def run_traceability_query_layer(recon: dict) -> dict:
        from pipeline.query.runner import run_catalog
        from pipeline.traceability.catalog import CATALOG
        label = sorted(recon["batch_labels"].split(","))[-1] if recon["batch_labels"] else "scheduled"
        r = run_catalog(label, triggered_by="airflow", catalog=CATALOG, snapshot_subdir="trc")
        return {"executions": r["executions"], "failed": r["failed"], "label": label}

    @task(pool=DUCKDB_POOL)
    def capture_storage_metrics(q: dict) -> int:
        from pipeline.monitoring.storage import capture
        return len(capture(q["label"] + "__trc"))

    @task
    def pipeline_summary(load: dict, recon: dict, q: dict, n_storage: int) -> None:
        ctx = get_current_context()
        record_task("trc_traceability_pipeline", ctx["run_id"], q["label"], "pipeline_summary", "SUCCESS",
                    {"load": load, "reconcile": recon, "queries": q, "storage_rows": n_storage})

    load = build_traceability_mart()
    wait_for_speed_layer() >> check_new_trace_data() >> load
    recon = reconcile_traceability(load)
    q = run_traceability_query_layer(recon)
    pipeline_summary(load, recon, q, capture_storage_metrics(q))


trc_traceability_pipeline()
