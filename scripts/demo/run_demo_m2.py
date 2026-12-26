"""
Milestone-2 end-to-end demo on the docker stack (run on the host, stack already `docker compose up -d`):

  base load  -> sdi_batch_pipeline -> (MART_ASSET) -> sdi_bi_refresh        -> screenshots docs/dashboards/m2/base
  refresh 1  -> sdi_oversampling {"refresh_id":1} -> (LANDING/STREAM assets) -> batch + stream -> bi_refresh -> .../r1
  refresh 2  -> same with refresh_id 2                                                                      -> .../r2
  fault drill + evidence export (docs/evidence/m2/*.csv)

Only the first DAG of each chain is triggered by hand; everything downstream is started by Airflow
data-aware scheduling (Assets), which is the automation being demonstrated.

    python scripts/demo/run_demo_m2.py [--no-screens] [--from-stage r1]
"""
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SVC = "airflow-scheduler"
STAGES = ["base", "r1", "r2"]


def sh(*cmd: str, check=True) -> str:
    r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace")
    if check and r.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)}\n{r.stdout}\n{r.stderr}")
    return r.stdout


def af(*args: str, check=True) -> str:
    return sh("docker", "compose", "exec", "-T", SVC, "airflow", *args, check=check)


def runs(dag: str) -> list[dict]:
    out = af("dags", "list-runs", dag, "-o", "json", check=False)
    try:
        return json.loads(out[out.index("["):])
    except ValueError:
        return []


def wait_for(dag: str, n_success: int, timeout: int = 1800) -> None:
    """Block until `dag` has at least n_success successful runs (fail fast on a failed run)."""
    t0 = time.time()
    while time.time() - t0 < timeout:
        # cron runs ("scheduled__...") that found nothing end 'success' with skipped tasks -> ignore them
        rs = [r for r in runs(dag) if not str(r.get("run_id", "")).startswith("scheduled__")]
        ok = sum(r.get("state") == "success" for r in rs)
        if any(r.get("state") == "failed" for r in rs):
            raise RuntimeError(f"{dag} has a FAILED run: {[r for r in rs if r.get('state') == 'failed']}")
        if ok >= n_success:
            print(f"   {dag}: {ok} successful run(s)  ({time.time() - t0:.0f}s)")
            return
        time.sleep(10)
    raise TimeoutError(f"{dag} did not reach {n_success} successful runs in {timeout}s")


def screens(stage: str, enabled: bool) -> None:
    if enabled:
        time.sleep(35)                        # Grafana dashboards refresh every 30 s
        sh(sys.executable, "scripts/dashboards/capture_screens.py", stage)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-screens", action="store_true")
    ap.add_argument("--from-stage", default="base", choices=STAGES)
    a = ap.parse_args()
    shot = not a.no_screens
    start = STAGES.index(a.from_stage)
    print("== waiting for Airflow")
    for _ in range(60):
        if "sdi_bi_refresh" in af("dags", "list", check=False):
            break
        time.sleep(10)
    for dag in ("sdi_oversampling", "sdi_batch_pipeline", "sdi_stream_ingest", "sdi_bi_refresh"):
        af("dags", "unpause", dag, check=False)

    if start <= 0:
        print("== BASE LOAD: instructor dataset 2023-2025 -> landing zone")
        landing = ROOT / "data" / "landing"
        landing.mkdir(parents=True, exist_ok=True)
        for f in sorted((ROOT / "data" / "raw").glob("0*.csv")):
            shutil.copy2(f, landing / f.name)
        af("dags", "trigger", "sdi_batch_pipeline")
        wait_for("sdi_batch_pipeline", 1, timeout=3600)
        wait_for("sdi_bi_refresh", 1)
        screens("base", shot)

    for rid, stage in ((1, "r1"), (2, "r2")):
        if start > STAGES.index(stage):
            continue
        print(f"== REFRESH {rid}: oversample one quarter -> assets start batch + stream -> BI refresh")
        af("dags", "trigger", "sdi_oversampling", "--conf", json.dumps({"refresh_id": rid}))
        wait_for("sdi_oversampling", rid)
        wait_for("sdi_batch_pipeline", rid + 1)
        wait_for("sdi_stream_ingest", rid)
        wait_for("sdi_bi_refresh", rid + 1)
        screens(stage, shot)

    print("== fault drill: schema-broken file must be rejected by the ingestion API and logged")
    sh("docker", "compose", "exec", "-T", "ingest-api", "bash", "-c",
       "head -50 data/raw/06_hospital_demand_data.csv | cut -d, -f1-10 > /tmp/fault_drill__06_hospital_demand_data.csv && "
       "curl -s -X POST localhost:8000/ingest/batch -H 'content-type: application/json' "
       "-d '{\"path\": \"/tmp/fault_drill__06_hospital_demand_data.csv\", \"archive\": false}'", check=False)
    sh(sys.executable, "scripts/demo/export_evidence_m2.py")
    print("== done")


if __name__ == "__main__":
    main()
