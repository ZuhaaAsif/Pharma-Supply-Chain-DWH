"""
DAG 6 - ier_bi_refresh  (Phase 2: automated BI / dashboard refresh for the inventory mart)

  publish_bi_inv        DuckDB `inv` mart -> Postgres bi_inv.* serving layer, one atomic transaction
      -> reconcile_bi_inv   serving layer == mart (latest-day stock, total outbound, FEFO pick count), else fail
      -> capture_bi_query_stats   Grafana's own widget-query timings (pg_stat_statements)
      -> bi_summary         audit row in ops.pipeline_run              [emits INV_BI_ASSET]

Scheduled by data: runs every time ier_inventory_pipeline emits INV_MART_ASSET. The Grafana IER dashboards
auto-refresh every 30 s, so oversampling -> ingestion -> SDI mart -> inventory mart -> BI publish -> dashboard
runs hands-off after one manual trigger of sdi_oversampling.
"""
from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag, task, get_current_context

from sdi_common import deadline_for, DEFAULT_ARGS, DUCKDB_POOL, INV_BI_ASSET, INV_MART_ASSET, on_failure, record_task


@dag(
    dag_id="ier_bi_refresh",
    description="Phase 2: publish the inventory mart to the BI serving layer and refresh the IER dashboards",
    schedule=[INV_MART_ASSET],
    start_date=datetime(2026, 12, 1),
    catchup=False,
    deadline=deadline_for("ier_bi_refresh"),
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "on_failure_callback": on_failure},
    tags=["ier", "phase-2", "bi", "inventory"],
)
def ier_bi_refresh():

    @task(pool=DUCKDB_POOL)
    def publish_bi_inv() -> dict:
        from pipeline.inventory.publish import publish
        return publish(dag_run_id=get_current_context()["run_id"])

    @task(pool=DUCKDB_POOL)
    def reconcile_bi_inv(pub: dict) -> dict:
        from pipeline.inventory.publish import reconcile
        return {**reconcile(), "refresh_no": pub["refresh_no"]}

    @task
    def capture_bi_query_stats(recon: dict) -> int:
        from pipeline.bi.publish import capture_bi_queries
        return capture_bi_queries(100 + recon["refresh_no"], ("%bi_inv.%",))  # 100+n = Phase-2 refresh n

    @task(outlets=[INV_BI_ASSET])
    def bi_summary(pub: dict, recon: dict, n_stats: int) -> None:
        ctx = get_current_context()
        record_task("ier_bi_refresh", ctx["run_id"], pub["latest_label"], "bi_summary", "SUCCESS",
                    {"publish": pub, "reconcile": recon, "bi_query_stats_rows": n_stats})

    pub = publish_bi_inv()
    recon = reconcile_bi_inv(pub)
    bi_summary(pub, recon, capture_bi_query_stats(recon))


ier_bi_refresh()
