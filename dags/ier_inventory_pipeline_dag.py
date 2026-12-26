"""
DAG 5 - ier_inventory_pipeline  (Phase 2: Inventory, Expiry & Replenishment mart)

  check_new_snapshots          short-circuit: are there validated staging rows (02/03/04) above the mart watermarks?
      -> build_inventory_mart  daily snapshot extraction, one SnapshotDate-month partition at a time; conformed
                               dim_medicine enrichment, SCD1 / inferred-member / junk dims, 3 fact types,
                               stock-status / days-of-cover / FEFO aggregates   (DuckDB schema `inv`)
      -> reconcile_inventory   staging rows == fact rows, no orphan keys - else the run fails
      -> run_inventory_query_layer   Phase 2 OLAP catalog, baseline vs optimized timings -> ops.query_log
                                     [emits INV_MART_ASSET -> starts ier_bi_refresh]
      -> capture_storage_metrics
      -> pipeline_summary

Scheduled by data: MART_ASSET is emitted by sdi_batch_pipeline after every ingestion -> staging -> SDI mart run
(the conformed dim_medicine is current by then). A daily 02:00 UTC run is the "daily snapshot extraction"
fallback; it skips itself when nothing new was staged.
"""
from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag, task, get_current_context
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable

from sdi_common import deadline_for, DEFAULT_ARGS, DUCKDB_POOL, INV_MART_ASSET, MART_ASSET, on_failure, record_task


@dag(
    dag_id="ier_inventory_pipeline",
    description="Phase 2: staging -> Inventory, Expiry & Replenishment mart -> query layer",
    schedule=AssetOrTimeSchedule(timetable=CronTriggerTimetable("0 2 * * *", timezone="UTC"), assets=[MART_ASSET]),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    deadline=deadline_for("ier_inventory_pipeline"),
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "on_failure_callback": on_failure},
    tags=["ier", "phase-2", "dwh", "inventory"],
)
def ier_inventory_pipeline():

    @task.short_circuit(pool=DUCKDB_POOL)
    def check_new_snapshots() -> bool:
        from pipeline.db import duck, pg_fetch
        stg = dict(pg_fetch("""SELECT 'warehouse', coalesce(max(_stg_id), 0) FROM staging.stg_warehouse
                               UNION ALL SELECT 'delivery', coalesce(max(_stg_id), 0) FROM staging.stg_delivery
                               UNION ALL SELECT 'manufacturing', coalesce(max(_stg_id), 0) FROM staging.stg_manufacturing"""))
        with duck(read_only=True) as con:
            has = con.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'inv' "
                              "AND table_name = 'etl_watermark'").fetchone()[0]
            marks = dict(con.execute("SELECT source_key, last_stg_id FROM inv.etl_watermark").fetchall()) if has else {}
        new = {k: v - marks.get(k, 0) for k, v in stg.items() if v > marks.get(k, 0)}
        print("new staging ids above watermark:", new or "none")
        return bool(new)

    @task(pool=DUCKDB_POOL)
    def build_inventory_mart() -> dict:
        from pipeline.inventory.transform import load_inventory_mart
        return load_inventory_mart()

    @task(pool=DUCKDB_POOL)
    def reconcile_inventory(load: dict) -> dict:
        from pipeline.inventory.transform import reconcile
        return {**reconcile(), "batch_labels": load["batch_labels"]}

    @task(outlets=[INV_MART_ASSET], pool=DUCKDB_POOL)
    def run_inventory_query_layer(recon: dict) -> dict:
        from pipeline.inventory.catalog import CATALOG
        from pipeline.query.runner import run_catalog
        label = sorted(recon["batch_labels"].split(","))[-1] if recon["batch_labels"] else "scheduled"
        r = run_catalog(label, triggered_by="airflow", catalog=CATALOG, snapshot_subdir="inv")
        return {"executions": r["executions"], "failed": r["failed"], "label": label}

    @task(pool=DUCKDB_POOL)
    def capture_storage_metrics(q: dict) -> int:
        from pipeline.monitoring.storage import capture
        return len(capture(q["label"]))

    @task
    def pipeline_summary(load: dict, recon: dict, q: dict, n_storage: int) -> None:
        ctx = get_current_context()
        record_task("ier_inventory_pipeline", ctx["run_id"], q["label"], "pipeline_summary", "SUCCESS",
                    {"load": load, "reconcile": recon, "queries": q, "storage_rows": n_storage})

    load = build_inventory_mart()
    check_new_snapshots() >> load
    recon = reconcile_inventory(load)
    q = run_inventory_query_layer(recon)
    pipeline_summary(load, recon, q, capture_storage_metrics(q))


ier_inventory_pipeline()
