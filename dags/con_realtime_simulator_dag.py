"""
DAG 12 - con_realtime_simulator  (Phase 4: multi-threaded 24/7 real-time operations simulation)

  prepare_quarter      generate the refresh quarter (oversampling engine, NOT published as one batch) and slice
                       every domain into 13 weekly slices on its event date
  run_simulation       6 threads: a simulated clock + one producer per domain (manufacturing releases, shipments,
                       warehouse snapshots, sales + hospital demand, IoT). Each week, batch domains drop their slice
                       into the landing zone (file watcher / sdi_batch_pipeline ingest it while the simulation is
                       still running) and the IoT thread streams the week's readings live through the ingestion API
                       (trc_telemetry_microbatch picks them up every 2 minutes -> live heatmaps move)
  record_generation    ops.oversampling_log row for the quarter                     [emits LANDING_ASSET: the final
                                                                                      slice is ingested at once]

Triggered by master_constellation with {"refresh_id": n, "mode": "realtime"} or by hand.
"""
from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag, get_current_context, task

from sdi_common import DEFAULT_ARGS, LANDING_ASSET, deadline_for, on_failure, record_task


@dag(
    dag_id="con_realtime_simulator",
    description="Phase 4: multi-threaded 24/7 simulation of manufacturing, shipments, warehouse, sales and IoT",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    deadline=deadline_for("con_realtime_simulator"),
    default_args={**DEFAULT_ARGS, "retries": 0, "on_failure_callback": on_failure},   # a replay must not double-post
    params={"refresh_id": 7, "tick_seconds": 45},
    tags=["con", "phase-4", "simulation", "real-time", "streaming"],
)
def con_realtime_simulator():

    def _args() -> tuple[int, float]:
        ctx = get_current_context()
        conf = {**ctx["params"], **(ctx["dag_run"].conf or {})}
        return int(conf["refresh_id"]), float(conf.get("tick_seconds") or 45)

    @task
    def prepare_quarter() -> dict:
        from pipeline.simulation.realtime import RealTimeSimulator
        rid, tick = _args()
        plan = RealTimeSimulator(rid, tick_seconds=tick).prepare()
        return {"refresh_id": rid, "rows_per_source": {k: sum(v.values()) for k, v in plan.items()}}

    @task
    def run_simulation(prep: dict) -> dict:
        from pipeline.simulation.realtime import RealTimeSimulator
        rid, tick = _args()
        res = RealTimeSimulator(rid, tick_seconds=tick).run()
        if res["errors"]:
            raise RuntimeError(f"simulation finished with errors: {res['errors'][:5]}")
        return res

    @task(outlets=[LANDING_ASSET])
    def record_generation(res: dict) -> None:
        from pipeline.simulation.realtime import log_generation
        rid, _ = _args()
        log_generation(rid)
        record_task("con_realtime_simulator", get_current_context()["run_id"], res["refresh_label"],
                    "record_generation", "SUCCESS", res)

    record_generation(run_simulation(prepare_quarter()))


con_realtime_simulator()
