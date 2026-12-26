"""
DAG 7 - trc_telemetry_microbatch  (Phase 3: high-frequency cold-chain stream processing, every 2 minutes)

Every 2 minutes the next micro-batches of validated IoT readings (staging.stg_iot, fed by sdi_stream_ingest)
are range-validated against the limits of the medicines each logger protects, folded into hourly thermal
exposure, and turned into excursion episodes (speed layer, Postgres trc_live.*). Live Grafana heatmaps read
these tables directly, so an excursion is on screen within one micro-batch of arriving in staging.

  ensure_speed_layer -> check_backlog (short-circuit: nothing new -> skip, the run costs ~1 s)
    -> refresh_validation_ranges (dynamic limits: zone = strictest stocked SKU, shipment = strictest line)
    -> process_microbatches (<= TRC_MAX_MICROBATCHES x TRC_MICROBATCH_ROWS, one transaction each)
    -> raise_excursion_alerts (open Critical/Major episodes -> task log + ops.pipeline_run)
    -> caught_up? (short-circuit) -> mark_speed_layer_current  [outlet TRC_LIVE_ASSET]

TRC_LIVE_ASSET is emitted only when the backlog reaches zero, so the (heavier) traceability mart DAG runs
once per new data set, not every 2 minutes. No DuckDB access here: the speed layer never waits for the
single-writer mart pool.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import Param, dag, task, get_current_context
from airflow.timetables.trigger import CronTriggerTimetable

from sdi_common import deadline_for, DEFAULT_ARGS, TRC_LIVE_ASSET, on_failure, record_task


@dag(
    dag_id="trc_telemetry_microbatch",
    description="Phase 3: 2-minute micro-batches - dynamic range validation, hourly thermal exposure, excursion alerts",
    schedule=CronTriggerTimetable("*/2 * * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    deadline=deadline_for("trc_telemetry_microbatch"),
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=15),
    default_args={**DEFAULT_ARGS, "retries": 1, "retry_delay": timedelta(seconds=15),
                  "execution_timeout": timedelta(minutes=10), "on_failure_callback": on_failure},
    params={"drain": Param(False, type="boolean", description="Backfill: process the whole backlog in this run"),
            "max_microbatches": Param(0, type="integer", minimum=0, description="0 = TRC_MAX_MICROBATCHES")},
    tags=["trc", "streaming", "micro-batch", "phase-3"],
)
def trc_telemetry_microbatch():

    @task
    def ensure_speed_layer() -> None:
        from pipeline.traceability.stream import ensure_schema
        ensure_schema()

    @task.short_circuit
    def check_backlog() -> bool:
        from pipeline.traceability.stream import backlog
        b = backlog()
        print(f"stg_iot watermark {b['watermark']} / max {b['max_stg_id']} -> backlog {b['backlog_rows']} readings")
        return b["backlog_rows"] > 0

    @task
    def refresh_validation_ranges() -> dict:
        from pipeline.traceability.stream import refresh_limits
        return refresh_limits()

    @task
    def process_microbatches(limits: dict) -> list[dict]:
        from pipeline.traceability.stream import run_microbatches
        ctx = get_current_context()
        p = ctx["params"]
        res = run_microbatches(ctx["run_id"], max_batches=int(p.get("max_microbatches") or 0) or None,
                               drain=bool(p.get("drain")))
        for r in res:
            print(f"micro-batch {r['microbatch_id']}: {r['readings']} readings ({r['rows_per_s']}/s), "
                  f"{r['temp_breaches']} temp / {r['hum_breaches']} humidity breaches, "
                  f"{r['excursions_opened']} opened / {r['excursions_closed']} closed, backlog {r['backlog_rows']}")
        return res

    @task
    def raise_excursion_alerts(results: list[dict]) -> dict:
        from pipeline.traceability.stream import open_alerts
        ctx = get_current_context()
        alerts = [a for a in open_alerts() if a["severity"] in ("Critical", "Major")]
        for a in alerts[:50]:
            print(f"ALERT [{a['severity']}] {a['type']} at {a['where']} (logger {a['device_id']}) since {a['start']}: "
                  f"peak {a['peak_dev']} beyond limit, {a['minutes']} min so far")
        summary = {"microbatches": len(results), "readings": sum(r["readings"] for r in results),
                   "opened": sum(r["excursions_opened"] for r in results),
                   "closed": sum(r["excursions_closed"] for r in results), "open_alerts": len(alerts),
                   "backlog_rows": results[-1]["backlog_rows"] if results else None}
        record_task("trc_telemetry_microbatch", ctx["run_id"], "stream", "raise_excursion_alerts", "SUCCESS", summary)
        return summary

    @task.short_circuit
    def caught_up(summary: dict) -> bool:
        return bool(summary["microbatches"]) and summary["backlog_rows"] == 0

    @task(outlets=[TRC_LIVE_ASSET])
    def mark_speed_layer_current() -> None:
        print("speed layer caught up with staging -> TRC_LIVE_ASSET (schedules trc_traceability_pipeline)")

    s = ensure_speed_layer()
    gate = check_backlog()
    lim = refresh_validation_ranges()
    s >> gate >> lim
    summary = raise_excursion_alerts(process_microbatches(lim))
    caught_up(summary) >> mark_speed_layer_current()


trc_telemetry_microbatch()
