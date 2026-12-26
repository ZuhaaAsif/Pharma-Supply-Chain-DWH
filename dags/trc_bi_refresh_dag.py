"""
DAG 9 - trc_bi_refresh  (Phase 3: automated BI / dashboard refresh for the traceability & cold-chain mart)

  publish_bi_trc        DuckDB `trc` mart -> Postgres bi_trc.* serving layer, one atomic transaction
      -> reconcile_bi_trc   serving layer == mart (shipment lines, OTIF lines, freight, excursions, zone readings)
      -> capture_bi_query_stats   Grafana's own widget-query timings on bi_trc / trc_live (pg_stat_statements)
      -> bi_summary         audit row in ops.pipeline_run              [emits TRC_BI_ASSET]

Scheduled by data: runs every time trc_traceability_pipeline emits TRC_MART_ASSET. The live heatmap panels do
not wait for this DAG - they read the speed layer that trc_telemetry_microbatch updates every 2 minutes.
"""
from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag, task, get_current_context

from sdi_common import deadline_for, DEFAULT_ARGS, DUCKDB_POOL, TRC_BI_ASSET, TRC_MART_ASSET, on_failure, record_task


@dag(
    dag_id="trc_bi_refresh",
    description="Phase 3: publish the traceability mart to the BI serving layer and refresh the TRC dashboards",
    schedule=[TRC_MART_ASSET],
    start_date=datetime(2026, 12, 1),
    catchup=False,
    deadline=deadline_for("trc_bi_refresh"),
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "on_failure_callback": on_failure},
    tags=["trc", "phase-3", "bi", "cold-chain"],
)
def trc_bi_refresh():

    @task(pool=DUCKDB_POOL)
    def publish_bi_trc() -> dict:
        from pipeline.traceability.publish import publish
        return publish(dag_run_id=get_current_context()["run_id"])

    @task(pool=DUCKDB_POOL)
    def reconcile_bi_trc(pub: dict) -> dict:
        from pipeline.traceability.publish import reconcile
        return {**reconcile(), "refresh_no": pub["refresh_no"]}

    @task
    def capture_bi_query_stats(recon: dict) -> int:
        from pipeline.bi.publish import capture_bi_queries
        return capture_bi_queries(200 + recon["refresh_no"], ("%bi_trc.%", "%trc_live.%"))  # 200+n = Phase-3 refresh n

    @task(outlets=[TRC_BI_ASSET])
    def bi_summary(pub: dict, recon: dict, n_stats: int) -> None:
        ctx = get_current_context()
        record_task("trc_bi_refresh", ctx["run_id"], pub["latest_label"], "bi_summary", "SUCCESS",
                    {"publish": pub, "reconcile": recon, "bi_query_stats_rows": n_stats})

    pub = publish_bi_trc()
    recon = reconcile_bi_trc(pub)
    bi_summary(pub, recon, capture_bi_query_stats(recon))


trc_bi_refresh()
