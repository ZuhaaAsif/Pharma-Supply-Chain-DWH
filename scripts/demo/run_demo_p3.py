"""
Phase-3 (End-to-End Traceability & Cold-Chain) refresh demo on the docker stack (run on the host, stack already up,
Phase-1 and Phase-2 data already loaded, i.e. refreshes 1-4 done):

  base  : trc_telemetry_microbatch (every 2 min) drains the IoT history into the speed layer -> TRC_LIVE_ASSET;
          with INV_MART_ASSET already present the cross-mart condition starts trc_traceability_pipeline
          -> TRC_MART_ASSET -> trc_bi_refresh                                   -> screenshots docs/dashboards/p3/base
  r1    : sdi_oversampling {"refresh_id": 5} (2027Q1) -> LANDING / STREAM assets -> sdi_batch_pipeline + sdi_stream_ingest
          -> MART_ASSET -> ier_inventory_pipeline -> INV_MART_ASSET; micro-batches catch up -> TRC_LIVE_ASSET
          -> trc_traceability_pipeline -> trc_bi_refresh                                         -> .../p3/r1
  r2    : same with refresh_id 6 (2027Q2)                                                          -> .../p3/r2

Only sdi_oversampling is triggered by hand for a refresh; everything downstream is started by Airflow assets
and the 2-minute schedule. (The base drain is also triggered once by hand with {"drain": true} so it does not
wait for ~10 scheduled 2-minute runs.)

    python scripts/demo/run_demo_p3.py [--no-screens] [--from-stage r1]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from run_demo_m2 import af, sh  # noqa: E402
from run_demo_p2 import run_ids, wait_new_success  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
STAGES = ["base", "r1", "r2"]
DAGS = ("sdi_oversampling", "sdi_batch_pipeline", "sdi_stream_ingest", "sdi_bi_refresh", "ier_inventory_pipeline",
        "ier_bi_refresh", "trc_telemetry_microbatch", "trc_traceability_pipeline", "trc_bi_refresh")


def wait_trc(before: dict) -> None:
    """Wait for the traceability mart run, then its BI refresh; on failure print the task states so the cause is visible."""
    for dag in ("trc_traceability_pipeline", "trc_bi_refresh"):
        try:
            wait_new_success(dag, before[dag], any_type=True, timeout=5400)
        except (TimeoutError, RuntimeError):
            for run in af("dags", "list-runs", dag, "-o", "plain", check=False).splitlines()[:4]:
                print("   ", run)
            rid = next((ln.split()[1] for ln in af("dags", "list-runs", dag, "-o", "plain", check=False).splitlines()[1:2]), None)
            if rid:
                print(af("tasks", "states-for-dag-run", dag, rid, "-o", "plain", check=False))
            raise


def screens(stage: str, enabled: bool) -> None:
    sh(sys.executable, "scripts/dashboards/run_panel_queries.py", "--dir", "grafana/trc_dashboards", "--stage", stage, check=False)
    sh(sys.executable, "scripts/demo/export_evidence_p3.py", stage, check=False)
    if enabled:
        import time
        time.sleep(65)                                   # TRC dashboards poll every minute
        sh(sys.executable, "scripts/dashboards/capture_screens.py", stage, "--phase", "3")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-screens", action="store_true")
    ap.add_argument("--from-stage", default="base", choices=STAGES)
    a = ap.parse_args()
    shot, start = not a.no_screens, STAGES.index(a.from_stage)
    for dag in DAGS:
        af("dags", "unpause", dag, check=False)

    if start <= 0:
        print("== PHASE 3 BASE LOAD: speed layer backfilled from staging, then the traceability mart (history through Dec 2026)")
        before = {d: run_ids(d) for d in DAGS}
        af("dags", "trigger", "trc_telemetry_microbatch", "--conf", json.dumps({"drain": True}))
        wait_new_success("trc_telemetry_microbatch", before["trc_telemetry_microbatch"])
        if not run_ids("ier_inventory_pipeline"):
            raise SystemExit("run the Phase-2 demo first (the inventory mart provides the conformed dimensions)")
        af("dags", "trigger", "trc_traceability_pipeline")     # INV_MART_ASSET was consumed earlier -> start once by hand
        wait_trc(before)
        screens("base", shot)

    for rid, stage in ((5, "r1"), (6, "r2")):
        if start > STAGES.index(stage):
            continue
        print(f"== PHASE 3 REFRESH {rid - 4}: oversample 2027Q{rid - 4} -> ingestion -> marts -> micro-batches -> traceability -> BI")
        before = {d: run_ids(d) for d in DAGS}
        af("dags", "trigger", "sdi_oversampling", "--conf", json.dumps({"refresh_id": rid}))
        wait_new_success("sdi_oversampling", before["sdi_oversampling"])
        wait_new_success("sdi_batch_pipeline", before["sdi_batch_pipeline"], any_type=True)
        wait_new_success("ier_inventory_pipeline", before["ier_inventory_pipeline"], any_type=True)
        wait_trc(before)
        screens(stage, shot)
    print("== done")


if __name__ == "__main__":
    os.chdir(ROOT)
    main()
