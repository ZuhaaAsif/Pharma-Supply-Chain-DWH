"""
Phase-2 (Inventory, Expiry & Replenishment) refresh demo on the docker stack (run on the host, stack already up,
Phase-1 data already loaded):

  base  : ier_inventory_pipeline backfills the inventory mart from everything staged so far (data through Jun 2026)
          -> (INV_MART_ASSET) -> ier_bi_refresh                               -> screenshots docs/dashboards/p2/base
  r1    : sdi_oversampling {"refresh_id": 3} (2026Q3) -> LANDING/STREAM assets -> sdi_batch_pipeline (ingest, validate,
          SDI mart) -> MART_ASSET -> ier_inventory_pipeline -> INV_MART_ASSET -> ier_bi_refresh      -> .../p2/r1
  r2    : same with refresh_id 4 (2026Q4)                                                            -> .../p2/r2

Only sdi_oversampling is triggered by hand for a refresh; everything downstream is started by Airflow assets.

    python scripts/demo/run_demo_p2.py [--no-screens] [--from-stage r1]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from run_demo_m2 import af, runs, sh  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
STAGES = ["base", "r1", "r2"]
DAGS = ("sdi_oversampling", "sdi_batch_pipeline", "sdi_stream_ingest", "sdi_bi_refresh", "ier_inventory_pipeline",
        "ier_bi_refresh")


def run_ids(dag: str) -> set[str]:
    return {r["run_id"] for r in runs(dag)}


def wait_new_success(dag: str, before: set[str], timeout: int = 3600, any_type: bool = False) -> dict:
    """Block until `dag` has a NEW successful run (not in `before`). Fails fast on a new failed run."""
    t0 = time.time()
    while time.time() - t0 < timeout:
        new = [r for r in runs(dag) if r["run_id"] not in before
               and (any_type or not str(r["run_id"]).startswith("scheduled__"))]
        bad = [r for r in new if r.get("state") == "failed"]
        if bad:
            raise RuntimeError(f"{dag} FAILED: {bad}")
        ok = [r for r in new if r.get("state") == "success"]
        if ok:
            print(f"   {dag}: {ok[0]['run_id']} success ({time.time() - t0:.0f}s)")
            return ok[0]
        time.sleep(10)
    raise TimeoutError(f"{dag}: no new successful run within {timeout}s")


def screens(stage: str, enabled: bool) -> None:
    if enabled:
        time.sleep(35)                                   # Grafana dashboards poll every 30 s
        sh(sys.executable, "scripts/dashboards/capture_screens.py", stage, "--phase", "2")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-screens", action="store_true")
    ap.add_argument("--from-stage", default="base", choices=STAGES)
    a = ap.parse_args()
    shot, start = not a.no_screens, STAGES.index(a.from_stage)
    for dag in DAGS:
        af("dags", "unpause", dag, check=False)

    if start <= 0:
        print("== PHASE 2 BASE LOAD: inventory mart backfilled from staging (history through Jun 2026)")
        before = run_ids("ier_bi_refresh")
        af("dags", "trigger", "ier_inventory_pipeline")
        wait_new_success("ier_bi_refresh", before)
        screens("base", shot)

    for rid, stage in ((3, "r1"), (4, "r2")):
        if start > STAGES.index(stage):
            continue
        print(f"== PHASE 2 REFRESH {rid - 2}: oversample 2026Q{rid} -> assets start ingestion -> SDI mart -> inventory mart -> BI")
        before = {d: run_ids(d) for d in DAGS}
        af("dags", "trigger", "sdi_oversampling", "--conf", json.dumps({"refresh_id": rid}))
        wait_new_success("sdi_oversampling", before["sdi_oversampling"])
        wait_new_success("sdi_batch_pipeline", before["sdi_batch_pipeline"], any_type=True)
        wait_new_success("ier_inventory_pipeline", before["ier_inventory_pipeline"], any_type=True)
        wait_new_success("ier_bi_refresh", before["ier_bi_refresh"])
        wait_new_success("sdi_stream_ingest", before["sdi_stream_ingest"])
        screens(stage, shot)

    sh(sys.executable, "scripts/demo/export_evidence_p2.py")
    print("== done")


if __name__ == "__main__":
    os.chdir(ROOT)
    main()
