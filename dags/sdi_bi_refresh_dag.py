"""
DAG 4 - sdi_bi_refresh  (Milestone 2: automated BI / dashboard refresh)

  publish_bi_layer      DuckDB gold mart -> Postgres bi.* serving layer, one atomic transaction
      -> reconcile_bi   bi totals == mart totals, else the run fails (a dashboard never shows wrong numbers)
      -> capture_bi_query_stats   Grafana's own widget-query timings from pg_stat_statements
      -> bi_summary     audit row in ops.pipeline_run           [emits BI_ASSET]

Scheduled by data: it runs automatically every time sdi_batch_pipeline emits MART_ASSET (after the
mart + query layer are refreshed). The Grafana BI dashboards auto-refresh every 30 s, so the chain
oversampling -> ingestion -> mart -> BI publish -> dashboard is fully hands-off.
"""
from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag, task, get_current_context

from sdi_common import deadline_for, BI_ASSET, DEFAULT_ARGS, MART_ASSET, on_failure, record_task


@dag(
    dag_id="sdi_bi_refresh",
    description="Publish the SDI mart to the BI serving layer and refresh the business dashboards",
    schedule=[MART_ASSET],
    start_date=datetime(2026, 11, 1),
    catchup=False,
    deadline=deadline_for("sdi_bi_refresh"),
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "on_failure_callback": on_failure},
    tags=["sdi", "bi", "milestone-2"],
)
def sdi_bi_refresh():

    @task(pool="duckdb_mart")          # reads the mart -> serialised with every other DuckDB task
    def publish_bi_layer() -> dict:
        from pipeline.bi.publish import publish
        return publish(dag_run_id=get_current_context()["run_id"])

    @task(pool="duckdb_mart")
    def reconcile_bi(pub: dict) -> dict:
        from pipeline.bi.publish import reconcile
        return {**reconcile(), "refresh_no": pub["refresh_no"]}

    @task
    def capture_bi_query_stats(recon: dict) -> int:
        from pipeline.bi.publish import capture_bi_queries
        return capture_bi_queries(recon["refresh_no"])

    @task(outlets=[BI_ASSET])
    def bi_summary(pub: dict, recon: dict, n_stats: int) -> None:
        ctx = get_current_context()
        record_task("sdi_bi_refresh", ctx["run_id"], pub["latest_label"], "bi_summary", "SUCCESS",
                    {"publish": pub, "reconcile": recon, "bi_query_stats_rows": n_stats})

    pub = publish_bi_layer()
    recon = reconcile_bi(pub)
    bi_summary(pub, recon, capture_bi_query_stats(recon))


sdi_bi_refresh()
