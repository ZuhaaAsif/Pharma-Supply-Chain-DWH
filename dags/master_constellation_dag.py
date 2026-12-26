"""
DAG 11 - master_constellation  (Phase 4: master orchestrated workflow of the Enterprise Fact Constellation)

  start_refresh (branch)        conf {"refresh_id": n}                  -> trigger_oversampling (one quarterly batch)
                                conf {"refresh_id": n, "mode": "realtime"} -> trigger_realtime_simulator
                                no conf                                  -> straight to the sensors
  trigger_oversampling          TriggerDagRunOperator(sdi_oversampling, wait_for_completion) - the generator publishes
                                the batch files + IoT stream; from there every mart DAG starts itself (Airflow assets)
  trigger_realtime_simulator    TriggerDagRunOperator(con_realtime_simulator) - the same quarter replayed 24/7-style by
                                the multi-threaded simulator (weekly slices per domain + live IoT stream)
  CROSS-MART DEPENDENCY SENSORS (reschedule mode, one per mart, in dependency order):
      wait_sdi_mart   ->  wait_ier_mart  ->  wait_trc_mart
                      Phase 1 sales mart and its BI layer contain the target refresh  (bi.refresh_log)
                      Phase 2 inventory mart (depends on SDI's conformed dim_medicine)  (bi_inv.refresh_log)
                      Phase 3 traceability mart (depends on IER dims + the speed layer) (bi_trc.refresh_log)
  check_constellation_needed    short-circuit: target refresh not yet in con.etl_load_log (or conf force)
  build_constellation           con.* : weekly position fact, replenishment plan, lot expiry forecast, KPIs
  reconcile_constellation       drill-across == source facts (no fan-out), else the run fails
  run_constellation_query_layer multi-fact catalog, baseline (drill-across raw facts) vs optimized   [CON_ASSET]
  publish_bi_con -> reconcile_bi_con -> capture_bi_query_stats    Postgres bi_con.* (360-degree dashboard)
  capture_storage_metrics
  sla_check_and_summary         per-task SLA check -> ops.sla_event, audit row             [CON_BI_ASSET]

Schedules: (1) manual / API trigger with {"refresh_id": 7|8} runs the WHOLE enterprise refresh end to end;
(2) by data: whenever all three BI layers have been republished (BI_ASSET & INV_BI_ASSET & TRC_BI_ASSET);
(3) daily 04:00 UTC fallback. Runs (2) and (3) short-circuit when the constellation is already current.
SLA: Airflow 3 deadline alert (150 min from queued) + per-task SLA targets + retry policy (see
pipeline/orchestration/sla.py).
"""
from __future__ import annotations

import time
from datetime import datetime

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import PokeReturnValue, dag, get_current_context, task
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable

from sdi_common import (BI_ASSET, CON_ASSET, CON_BI_ASSET, DEFAULT_ARGS, DUCKDB_POOL, INV_BI_ASSET, TRC_BI_ASSET,
                        deadline_for, on_failure, record_task)

SENSOR = dict(poke_interval=60, timeout=3 * 3600, mode="reschedule")


def _target_label() -> str:
    """The refresh this run must deliver: the conf refresh_id, else the newest refresh the generator produced."""
    from pipeline import config
    from pipeline.db import pg_fetch
    conf = (get_current_context()["dag_run"].conf or {})
    if conf.get("refresh_id"):
        return config.REFRESHES[int(conf["refresh_id"])]["label"]
    row = pg_fetch("SELECT max(refresh_label) FROM ops.oversampling_log")[0][0]
    return row or "base"


def _bi_has(table: str, label: str) -> tuple[bool, str | None]:
    from pipeline.db import pg_fetch
    try:
        rows = pg_fetch(f"SELECT batch_labels, latest_label FROM {table} ORDER BY published_at DESC LIMIT 1")
    except Exception as e:          # schema not created yet -> not ready
        return False, str(e)[:80]
    if not rows:
        return False, None
    labels, latest = rows[0]
    # EXACT label match: the real-time simulator publishes weekly slices '<label>-wNN' and the plain <label> last
    return (label == "base" or label in (labels or "").split(",") or label == latest), latest


@dag(
    dag_id="master_constellation",
    description="Phase 4: master workflow - refresh all marts, cross-mart sensors, fact constellation, 360 BI, SLA",
    schedule=AssetOrTimeSchedule(timetable=CronTriggerTimetable("0 4 * * *", timezone="UTC"),
                                 assets=(BI_ASSET & INV_BI_ASSET & TRC_BI_ASSET)),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    render_template_as_native_obj=True,     # conf passed on to sdi_oversampling keeps refresh_id an integer
    deadline=deadline_for("master_constellation"),
    default_args={**DEFAULT_ARGS, "on_failure_callback": on_failure},
    params={"refresh_id": None, "mode": "batch", "tick_seconds": 45, "force": False},
    tags=["con", "phase-4", "master", "constellation", "sla"],
)
def master_constellation():

    @task.branch
    def start_refresh() -> str:
        conf = get_current_context()["dag_run"].conf or {}
        if not conf.get("refresh_id"):
            return "wait_sdi_mart"
        return "trigger_realtime_simulator" if conf.get("mode") == "realtime" else "trigger_oversampling"

    trigger = TriggerDagRunOperator(
        task_id="trigger_oversampling", trigger_dag_id="sdi_oversampling",
        conf={"refresh_id": "{{ dag_run.conf.get('refresh_id') }}"},
        wait_for_completion=True, poke_interval=30, allowed_states=["success"], failed_states=["failed"],
        deferrable=False)
    simulate = TriggerDagRunOperator(
        task_id="trigger_realtime_simulator", trigger_dag_id="con_realtime_simulator",
        conf={"refresh_id": "{{ dag_run.conf.get('refresh_id') }}",
              "tick_seconds": "{{ dag_run.conf.get('tick_seconds', 45) }}"},
        wait_for_completion=True, poke_interval=30, allowed_states=["success"], failed_states=["failed"],
        deferrable=False)

    def _sensor(name: str, table: str, mart: str):
        @task.sensor(task_id=name, trigger_rule="none_failed_min_one_success", **SENSOR)
        def _wait() -> PokeReturnValue:
            label = _target_label()
            ok, latest = _bi_has(table, label)
            print(f"{mart}: waiting for {label}; latest published = {latest}; ready = {ok}")
            return PokeReturnValue(is_done=ok, xcom_value={"mart": mart, "label": label, "latest": latest,
                                                           "ready_at": time.time()})
        return _wait

    wait_sdi = _sensor("wait_sdi_mart", "bi.refresh_log", "SDI (Phase 1)")()
    wait_ier = _sensor("wait_ier_mart", "bi_inv.refresh_log", "IER (Phase 2)")()
    wait_trc = _sensor("wait_trc_mart", "bi_trc.refresh_log", "TRC (Phase 3)")()

    @task.short_circuit(pool=DUCKDB_POOL)
    def check_constellation_needed(trc: dict) -> bool:
        from pipeline.db import duck
        conf = get_current_context()["dag_run"].conf or {}
        label = trc["label"]
        with duck(read_only=True) as con:
            has = con.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'con' "
                              "AND table_name = 'etl_load_log'").fetchone()[0]
            done = has and con.execute("SELECT count(*) FROM con.etl_load_log WHERE plan_label = ?",
                                       [label]).fetchone()[0] > 0
        print(f"target {label}: constellation already built = {bool(done)}; force = {conf.get('force')}")
        return bool(conf.get("force")) or not done

    @task(pool=DUCKDB_POOL)
    def build_constellation(trc: dict) -> dict:
        from pipeline.constellation.transform import load_constellation
        t0 = time.perf_counter()
        out = load_constellation(plan_label=trc["label"])
        return {**out, "task_s": time.perf_counter() - t0}

    @task(pool=DUCKDB_POOL)
    def reconcile_constellation(load: dict) -> dict:
        from pipeline.constellation.transform import reconcile
        t0 = time.perf_counter()
        return {**reconcile(), "plan_label": load["plan_label"], "task_s": time.perf_counter() - t0}

    @task(outlets=[CON_ASSET], pool=DUCKDB_POOL)
    def run_constellation_query_layer(recon: dict) -> dict:
        from pipeline.constellation.catalog import CATALOG
        from pipeline.query.runner import run_catalog
        t0 = time.perf_counter()
        r = run_catalog(recon["plan_label"], triggered_by="airflow", catalog=CATALOG, snapshot_subdir="constellation")  # not "con": reserved device name on Windows
        return {"executions": r["executions"], "failed": r["failed"], "label": recon["plan_label"],
                "task_s": time.perf_counter() - t0}

    @task(pool=DUCKDB_POOL)
    def publish_bi_con(q: dict) -> dict:
        from pipeline.constellation.publish import publish
        t0 = time.perf_counter()
        return {**publish(dag_run_id=get_current_context()["run_id"]), "task_s": time.perf_counter() - t0}

    @task(pool=DUCKDB_POOL)
    def reconcile_bi_con(pub: dict) -> dict:
        from pipeline.constellation.publish import reconcile
        t0 = time.perf_counter()
        return {**reconcile(), "plan_no": pub["plan_no"], "task_s": time.perf_counter() - t0}

    @task
    def capture_bi_query_stats(recon: dict) -> int:
        from pipeline.bi.publish import capture_bi_queries
        return capture_bi_queries(300 + recon["plan_no"], ("%bi_con.%",))     # 300+n = Phase-4 plan n

    @task(pool=DUCKDB_POOL)
    def capture_storage_metrics(q: dict) -> dict:
        from pipeline.monitoring.storage import capture
        t0 = time.perf_counter()
        return {"rows": len(capture(q["label"] + "__con")), "task_s": time.perf_counter() - t0}

    @task(outlets=[CON_BI_ASSET])
    def sla_check_and_summary(load: dict, recon: dict, q: dict, pub: dict, brecon: dict, n_stats: int,
                              storage: dict) -> dict:
        from pipeline.orchestration.sla import check_task_slas
        ctx = get_current_context()
        durations = {"build_constellation": load["task_s"], "reconcile_constellation": recon["task_s"],
                     "run_constellation_query_layer": q["task_s"], "publish_bi_con": pub["task_s"],
                     "reconcile_bi_con": brecon["task_s"], "capture_storage_metrics": storage["task_s"]}
        breaches = check_task_slas("master_constellation", ctx["run_id"], durations)
        record_task("master_constellation", ctx["run_id"], load["plan_label"], "sla_check_and_summary", "SUCCESS",
                    {"load": {k: v for k, v in load.items() if k != "refresh_kpis"}, "refresh_kpis": load.get("refresh_kpis"),
                     "reconcile": recon, "queries": q, "publish": pub, "bi_reconcile": brecon,
                     "bi_query_stats_rows": n_stats, "storage": storage, "sla_breaches": breaches})
        return {"plan_label": load["plan_label"], "sla_breaches": breaches}

    branch = start_refresh()
    branch >> [trigger, simulate, wait_sdi]
    [trigger, simulate] >> wait_sdi
    wait_sdi >> wait_ier >> wait_trc
    gate = check_constellation_needed(wait_trc)
    load = build_constellation(wait_trc)
    gate >> load
    recon = reconcile_constellation(load)
    q = run_constellation_query_layer(recon)
    pub = publish_bi_con(q)
    brecon = reconcile_bi_con(pub)
    sla_check_and_summary(load, recon, q, pub, brecon, capture_bi_query_stats(brecon), capture_storage_metrics(q))


master_constellation()
