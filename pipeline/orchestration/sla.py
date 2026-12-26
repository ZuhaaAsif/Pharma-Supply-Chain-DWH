"""
SLA monitoring and retry policy for the enterprise workflow (Phase 4).

Airflow 3 replaced the old `sla=` / sla_miss_callback with DEADLINE ALERTS: a DAG declares
`deadline=DeadlineAlert(reference, interval, callback)` and, when a run is still not finished `interval` after the
reference time (here: when the run was queued), the TRIGGERER awaits the callback. Ours writes the miss to
ops.sla_event, which the unified DE observability dashboard shows next to the per-task SLA checks below.

Three layers:
  1. run deadline   DeadlineAlert per DAG (DAG_DEADLINES)                        -> kind DEADLINE_MISSED
  2. task SLA       task duration vs TASK_SLA_SECONDS, checked after the run      -> kind TASK_SLA_BREACH / RUN_OK
  3. retry policy   RETRY_POLICY (retries with exponential back-off + max delay); every retry is logged by
                    on_retry() -> kind TASK_RETRY, so flaky tasks become visible instead of silently healing
"""
from __future__ import annotations

import json
import logging
from datetime import timedelta

log = logging.getLogger(__name__)

# end-to-end run deadlines (minutes from queued) - sized from the measured run times on the 4 GB laptop VM x ~2
DAG_DEADLINES = {
    "master_constellation": 150, "sdi_oversampling": 15, "sdi_batch_pipeline": 60, "sdi_stream_ingest": 20,
    "sdi_bi_refresh": 10, "ier_inventory_pipeline": 30, "ier_bi_refresh": 10, "trc_telemetry_microbatch": 4,
    "trc_traceability_pipeline": 45, "trc_bi_refresh": 10, "con_realtime_simulator": 90,
    "con_sla_fire_drill": 1,          # manual demo: proves the deadline alert path end to end
}
# per-task targets (seconds) checked by check_task_slas(); tasks not listed use DEFAULT_TASK_SLA_S
TASK_SLA_SECONDS = {
    "build_constellation": 300, "reconcile_constellation": 60, "run_constellation_query_layer": 240,
    "publish_bi_con": 120, "reconcile_bi_con": 60, "capture_storage_metrics": 120,
}
DEFAULT_TASK_SLA_S = 600

RETRY_POLICY = {
    "retries": 3,
    "retry_delay": timedelta(seconds=20),
    "retry_exponential_backoff": True,       # 20 s, 40 s, 80 s ...
    "max_retry_delay": timedelta(minutes=5),
}


_TABLE_READY = False
SLA_DDL = """CREATE TABLE IF NOT EXISTS ops.sla_event (
    id bigserial PRIMARY KEY, recorded_at timestamptz NOT NULL DEFAULT now(), dag_id text, dag_run_id text, task_id text,
    kind text, target_seconds double precision, actual_seconds double precision, details jsonb)"""


def _insert(dag_id, run_id, task_id, kind, target, actual, details) -> None:
    global _TABLE_READY
    from pipeline.db import pg_exec
    if not _TABLE_READY:
        pg_exec(SLA_DDL)
        _TABLE_READY = True
    pg_exec("""INSERT INTO ops.sla_event (dag_id, dag_run_id, task_id, kind, target_seconds, actual_seconds, details)
               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
            (dag_id, run_id, task_id, kind, target, actual, json.dumps(details, default=str)))


def _run_id_for_deadline(deadline_id: str) -> str | None:
    """Airflow 3.1 passes only {id, deadline_time} to the callback: resolve the DAG run from the metadata DB."""
    try:
        import psycopg2
        from pipeline import config
        with psycopg2.connect(config.PG_DSN.rsplit("/", 1)[0] + "/airflow") as c, c.cursor() as cur:
            cur.execute("SELECT r.run_id FROM deadline d JOIN dag_run r ON r.id = d.dagrun_id WHERE d.id = %s",
                        (deadline_id,))
            row = cur.fetchone()
            return row[0] if row else None
    except Exception:  # monitoring must never fail the alert
        return None


async def on_deadline_missed(context=None, **kwargs) -> None:
    """Awaited by the triggerer when a DAG run passes its deadline (Airflow 3 DeadlineAlert)."""
    import asyncio
    ctx = context or {}
    dag_run = ctx.get("dag_run") or {}
    get = (lambda k: dag_run.get(k)) if isinstance(dag_run, dict) else (lambda k: getattr(dag_run, k, None))
    dag_id = kwargs.get("dag_id") or get("dag_id")
    run_id = get("run_id")
    deadline = ctx.get("deadline") or kwargs.get("deadline") or {}
    if not run_id and isinstance(deadline, dict) and deadline.get("id"):
        run_id = await asyncio.to_thread(_run_id_for_deadline, str(deadline["id"]))
    target = 60.0 * float(kwargs.get("deadline_min") or DAG_DEADLINES.get(dag_id, 0))
    log.warning("DEADLINE MISSED: %s %s (target %.0f s)", dag_id, run_id, target)
    await asyncio.to_thread(_insert, dag_id, run_id, None, "DEADLINE_MISSED", target, None,
                            {"deadline": str(ctx.get("deadline")), "kwargs": kwargs})


def deadline_for(dag_id: str):
    """DeadlineAlert for a DAG (None if the Airflow version has no deadline alerts)."""
    try:
        from airflow.sdk.definitions.deadline import AsyncCallback, DeadlineAlert, DeadlineReference
    except ImportError:  # pragma: no cover - Airflow < 3.1
        return None
    minutes = DAG_DEADLINES[dag_id]
    return DeadlineAlert(reference=DeadlineReference.DAGRUN_QUEUED_AT, interval=timedelta(minutes=minutes),
                         callback=AsyncCallback("pipeline.orchestration.sla.on_deadline_missed",
                                                kwargs={"dag_id": dag_id, "deadline_min": minutes}))


def on_retry(context) -> None:
    ti = context["ti"]
    try:
        _insert(ti.dag_id, context["run_id"], ti.task_id, "TASK_RETRY", None, None,
                {"try_number": ti.try_number, "exception": str(context.get("exception"))[:500]})
    except Exception:  # never let monitoring break the task
        pass


def check_task_slas(dag_id: str, run_id: str, task_durations: dict[str, float]) -> dict:
    """Compare measured task durations with their targets; one event per task. Returns the breaches."""
    breaches = {}
    for task, secs in task_durations.items():
        if secs is None:
            continue
        target = TASK_SLA_SECONDS.get(task, DEFAULT_TASK_SLA_S)
        kind = "TASK_SLA_BREACH" if secs > target else "RUN_OK"
        if kind == "TASK_SLA_BREACH":
            breaches[task] = {"target_s": target, "actual_s": round(secs, 1)}
        _insert(dag_id, run_id, task, kind, target, secs, {})
    return breaches
