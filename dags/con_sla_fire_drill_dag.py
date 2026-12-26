"""
DAG 13 - con_sla_fire_drill  (Phase 4: proves the SLA monitoring path end to end)

A manual "fire drill": the DAG has a 1-minute Airflow 3 Deadline Alert and one task that deliberately runs for
~2.5 minutes. The deadline passes while the run is still going, the scheduler hands the AsyncCallback to the
triggerer, and pipeline.orchestration.sla.on_deadline_missed writes a DEADLINE_MISSED row to ops.sla_event - the
same path every production DAG uses, visible on the unified DE dashboard (CON 2). Never scheduled.
"""
from __future__ import annotations

import time
from datetime import datetime, timedelta

from airflow.sdk import dag, task
from airflow.sdk.definitions.deadline import AsyncCallback, DeadlineAlert, DeadlineReference

from sdi_common import DEFAULT_ARGS

# same callback as every production DAG (pipeline/orchestration/sla.py), only the interval is tiny
FIRE_DRILL_DEADLINE = DeadlineAlert(
    reference=DeadlineReference.DAGRUN_QUEUED_AT, interval=timedelta(minutes=1),
    callback=AsyncCallback("pipeline.orchestration.sla.on_deadline_missed",
                           kwargs={"dag_id": "con_sla_fire_drill", "deadline_min": 1}))


@dag(
    dag_id="con_sla_fire_drill",
    description="Phase 4: deliberately overruns a 1-minute deadline to demonstrate deadline alerting",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    deadline=FIRE_DRILL_DEADLINE,
    default_args={**DEFAULT_ARGS, "retries": 0},
    tags=["con", "phase-4", "sla"],
)
def con_sla_fire_drill():
    @task
    def slow_task(seconds: int = 150) -> int:
        time.sleep(seconds)
        return seconds

    slow_task()


con_sla_fire_drill()
