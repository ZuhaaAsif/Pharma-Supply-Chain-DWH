"""Exports the Milestone-2 run evidence (ops.*, bi.*, Airflow task states) to docs/evidence/m2/*.csv."""
from __future__ import annotations

import sys
from pathlib import Path

import warnings

import pandas as pd

warnings.filterwarnings("ignore", message="pandas only supports SQLAlchemy")
import psycopg2

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from pipeline import config  # noqa: E402

OUT = ROOT / "docs" / "evidence" / "m2"
TABLES = {
    "bi_refresh_log": "SELECT * FROM bi.refresh_log ORDER BY refresh_no",
    "bi_kpi_history": "SELECT * FROM bi.kpi_history ORDER BY refresh_no, kpi, segment",
    "bi_top_movers_history": "SELECT * FROM bi.top_movers_history ORDER BY refresh_no, tier, rank_no",
    "bi_query_stats": "SELECT * FROM ops.bi_query_stats ORDER BY captured_at, mean_ms DESC",
    "ops_pipeline_run": "SELECT * FROM ops.pipeline_run ORDER BY run_id",
    "ops_batch_load_log": "SELECT * FROM ops.batch_load_log ORDER BY load_id",
    "ops_stream_batch_log": "SELECT * FROM ops.stream_batch_log ORDER BY 1",
    "ops_query_log": "SELECT * FROM ops.query_log ORDER BY query_log_id",
    "ops_storage_snapshot": "SELECT * FROM ops.storage_snapshot ORDER BY 1",
    "ops_oversampling_log": "SELECT * FROM ops.oversampling_log ORDER BY id",
    "staging_rejects": "SELECT reject_id, source_key, batch_label, record_key, reason FROM staging.rejects ORDER BY 1",
}


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    with psycopg2.connect(config.PG_DSN) as c:
        for name, sql in TABLES.items():
            pd.read_sql(sql, c).to_csv(OUT / f"{name}.csv", index=False)
            print("  ", name)
    af_dsn = config.PG_DSN.rsplit("/", 1)[0] + "/airflow"
    with psycopg2.connect(af_dsn) as c:
        pd.read_sql("""SELECT ti.dag_id, ti.run_id, dr.state AS run_state, ti.task_id, ti.map_index, ti.state,
                              round(extract(epoch FROM ti.end_date - ti.start_date)::numeric, 2) AS duration_s, ti.try_number,
                              dr.run_type, dr.start_date AS run_start
                       FROM task_instance ti JOIN dag_run dr ON dr.dag_id = ti.dag_id AND dr.run_id = ti.run_id
                       WHERE ti.dag_id LIKE 'sdi_%%' ORDER BY dr.start_date, ti.start_date""", c) \
            .to_csv(OUT / "airflow_task_states.csv", index=False)
        print("   airflow_task_states")


if __name__ == "__main__":
    main()
