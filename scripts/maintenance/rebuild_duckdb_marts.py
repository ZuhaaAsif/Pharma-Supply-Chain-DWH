"""
Rebuilds the DuckDB file (data/warehouse/sdi_mart.duckdb) from what is already in Postgres, without re-ingesting.
Use it when the DuckDB file was lost (e.g. the project folder was replaced; data/warehouse/ is not in git) but the
Postgres volume still holds staging + the Phase-3 speed layer. Every mart keeps its watermarks INSIDE DuckDB, so with
an empty file each load simply starts from _stg_id 0 and rebuilds the full history:

  1. SDI mart (schema mart)            pipeline.mart.transform.load_mart          + staging == fact reconciliation
  2. IER inventory mart (schema inv)   pipeline.inventory.transform.load_inventory_mart + reconcile
  3. (--with-trc only) TRC traceability mart from the speed layer. Leave it out when you are about to run
     run_demo_p3.py: the trc_traceability_pipeline DAG builds it (and then triggers trc_bi_refresh).
The Postgres serving layers (bi.*, bi_inv.*, bi_trc.*) are not touched - they survived with the Postgres volume.

Run inside the Airflow container (stop nothing; the DuckDB pool keeps Airflow tasks from writing at the same time
only if no mart DAG is running - check the Airflow UI first):

    docker compose exec airflow-scheduler python /opt/airflow/project/scripts/maintenance/rebuild_duckdb_marts.py
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from pipeline import config  # noqa: E402
from pipeline.db import duck, pg_fetch  # noqa: E402


def step(name, fn):
    t0 = time.time()
    print(f"== {name} ...", flush=True)
    r = fn()
    print(f"   done in {time.time() - t0:.0f}s: {r}", flush=True)
    return r


def reconcile_sdi() -> dict:
    stg = pg_fetch("SELECT (SELECT count(*) FROM staging.stg_sales), (SELECT count(*) FROM staging.stg_hospital_demand)")[0]
    with duck(read_only=True) as con:
        m = con.execute("SELECT (SELECT count(*) FROM mart.fact_sales), (SELECT count(*) FROM mart.fact_hospital_demand)").fetchone()
    if tuple(stg) != tuple(m):
        raise ValueError(f"SDI reconciliation failed: staging {stg} vs mart {m}")
    return {"fact_sales": m[0], "fact_hospital_demand": m[1]}


def main() -> None:
    if config.DUCKDB_PATH.exists() and "--force" not in sys.argv:
        raise SystemExit(f"{config.DUCKDB_PATH} exists - nothing to rebuild (use --force to rebuild into it anyway)")
    from pipeline.mart.transform import load_mart
    from pipeline.inventory import transform as inv
    from pipeline.traceability import transform as trc
    step("SDI mart", load_mart)
    step("SDI reconcile", reconcile_sdi)
    step("IER inventory mart", inv.load_inventory_mart)
    step("IER reconcile", inv.reconcile)
    if "--with-trc" in sys.argv:
        step("TRC traceability mart", trc.load_traceability_mart)
        step("TRC reconcile", trc.reconcile)
    print("== DuckDB rebuilt:", config.DUCKDB_PATH)


if __name__ == "__main__":
    main()
