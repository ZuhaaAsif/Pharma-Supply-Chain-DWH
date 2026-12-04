"""Exports the Phase-2 run evidence (bi_inv.*, inv partition/load logs, ops.*, Airflow task states) to docs/evidence/p2/*.csv."""
from __future__ import annotations

import sys
import warnings
from pathlib import Path

import pandas as pd
import psycopg2

warnings.filterwarnings("ignore", message="pandas only supports SQLAlchemy")
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from pipeline import config  # noqa: E402
from pipeline.db import duck  # noqa: E402

OUT = ROOT / "docs" / "evidence" / "p2"
PG = {
    "bi_inv_refresh_log": "SELECT * FROM bi_inv.refresh_log ORDER BY refresh_no",
    "bi_inv_kpi_history": "SELECT * FROM bi_inv.kpi_history ORDER BY refresh_no, kpi, segment",
    "ops_pipeline_run_p2": "SELECT * FROM ops.pipeline_run WHERE dag_id LIKE 'ier_%%' OR batch_label LIKE 'refresh_03%%' "
                           "OR batch_label LIKE 'refresh_04%%' ORDER BY run_id",
    "ops_batch_load_log_p2": "SELECT * FROM ops.batch_load_log WHERE batch_label LIKE 'refresh_03%%' "
                             "OR batch_label LIKE 'refresh_04%%' ORDER BY load_id",
    "ops_query_log_p2": "SELECT * FROM ops.query_log WHERE dashboard LIKE 'IER%%' ORDER BY query_log_id",
    "ops_storage_snapshot_p2": "SELECT * FROM ops.storage_snapshot WHERE table_name LIKE 'inv.%%' ORDER BY 1",
    "ops_oversampling_log_p2": "SELECT * FROM ops.oversampling_log WHERE refresh_label LIKE 'refresh_03%%' "
                               "OR refresh_label LIKE 'refresh_04%%' ORDER BY id",
    "staging_rejects_p2": "SELECT reject_id, source_key, batch_label, record_key, reason FROM staging.rejects "
                          "WHERE source_key IN ('manufacturing', 'delivery', 'warehouse') ORDER BY 1",
}
DUCK = {
    "inv_etl_partition_log": "SELECT * FROM inv.etl_partition_log ORDER BY loaded_at, snapshot_month",
    "inv_etl_load_log": "SELECT * FROM inv.etl_load_log ORDER BY loaded_at",
    "inv_fact_rows_by_label": """SELECT 'fact_inventory_snapshot' AS fact, batch_label, count(*) AS rows FROM inv.fact_inventory_snapshot GROUP BY ALL
                                 UNION ALL SELECT 'fact_inbound_shipment', batch_label, count(*) FROM inv.fact_inbound_shipment GROUP BY ALL
                                 UNION ALL SELECT 'fact_production_batch', batch_label, count(*) FROM inv.fact_production_batch GROUP BY ALL
                                 ORDER BY 1, 2""",
}


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    with psycopg2.connect(config.PG_DSN) as c:
        for name, sql in PG.items():
            pd.read_sql(sql, c).to_csv(OUT / f"{name}.csv", index=False)
            print("  ", name)
    with duck(read_only=True) as con:
        for name, sql in DUCK.items():
            con.execute(sql).df().to_csv(OUT / f"{name}.csv", index=False)
            print("  ", name)
    with psycopg2.connect(config.PG_DSN.rsplit("/", 1)[0] + "/airflow") as c:
        pd.read_sql("""SELECT ti.dag_id, ti.run_id, dr.state AS run_state, ti.task_id, ti.map_index, ti.state,
                              round(extract(epoch FROM ti.end_date - ti.start_date)::numeric, 2) AS duration_s, ti.try_number,
                              dr.run_type, dr.start_date AS run_start
                       FROM task_instance ti JOIN dag_run dr ON dr.dag_id = ti.dag_id AND dr.run_id = ti.run_id
                       WHERE dr.start_date >= '2026-12-04' ORDER BY dr.start_date, ti.start_date""", c) \
            .to_csv(OUT / "airflow_task_states.csv", index=False)
        print("   airflow_task_states")


if __name__ == "__main__":
    main()
