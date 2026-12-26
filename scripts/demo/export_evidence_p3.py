"""
Exports the Phase-3 run evidence after a pipeline stage to docs/evidence/p3/<stage>/*.csv
(bi_trc.*, speed-layer counts, micro-batch log, trc partition / load logs, query timings, Airflow task states).

    python scripts/demo/export_evidence_p3.py base | r1 | r2
"""
from __future__ import annotations

import sys
import warnings
from pathlib import Path

import pandas as pd
import psycopg2

warnings.filterwarnings("ignore", message="pandas only supports SQLAlchemy")
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from pipeline import config  # noqa: E402
from pipeline.db import duck  # noqa: E402

PG = {
    "bi_trc_refresh_log": "SELECT * FROM bi_trc.refresh_log ORDER BY refresh_no",
    "bi_trc_kpi_history": "SELECT * FROM bi_trc.kpi_history ORDER BY refresh_no, kpi, segment",
    "bi_trc_carrier_scorecard": """SELECT carrier_name, transport_mode, sum(lines) lines, sum(otif_lines) otif_lines,
                                   round(100.0 * sum(otif_lines) / sum(lines), 2) otif_pct,
                                   round((sum(freight_cost_usd) / sum(shipped_packs))::numeric, 4) usd_per_pack
                                   FROM bi_trc.carrier_monthly GROUP BY 1, 2 ORDER BY 1, 2""",
    "bi_trc_excursions_by_batch": """SELECT batch_label, asset_type, severity, count(*) episodes, round(sum(duration_min)) minutes,
                                     round(sum(value_exposed_usd)::numeric) value_exposed_usd
                                     FROM bi_trc.excursions GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""",
    "bi_trc_verdicts": "SELECT cold_chain_status, count(*) shipments FROM bi_trc.vehicle_trips GROUP BY 1 ORDER BY 2 DESC",
    "trc_live_counts": """SELECT 'reading_check' t, count(*) n FROM trc_live.reading_check UNION ALL
                          SELECT 'hourly_exposure', count(*) FROM trc_live.hourly_exposure UNION ALL
                          SELECT 'excursion_event', count(*) FROM trc_live.excursion_event UNION ALL
                          SELECT 'excursion_open', count(*) FROM trc_live.excursion_event WHERE status = 'Open' UNION ALL
                          SELECT 'limits', count(*) FROM trc_live.limits""",
    "trc_live_validation": "SELECT asset_type, validation, count(*) readings FROM trc_live.reading_check GROUP BY 1, 2 ORDER BY 1, 2",
    "trc_live_limit_sources": "SELECT limit_source, asset_type, count(*) loggers FROM trc_live.limits GROUP BY 1, 2 ORDER BY 3 DESC",
    "ops_trc_microbatch_log": "SELECT * FROM ops.trc_microbatch_log ORDER BY microbatch_id",
    "ops_pipeline_run_p3": "SELECT * FROM ops.pipeline_run WHERE dag_id LIKE 'trc_%%' ORDER BY run_id",
    "ops_query_log_p3": "SELECT * FROM ops.query_log WHERE dashboard LIKE 'TRC%%' ORDER BY query_log_id",
    "ops_storage_snapshot_p3": """SELECT * FROM ops.storage_snapshot WHERE table_name LIKE 'trc.%%' OR layer = 'speed'
                                  ORDER BY captured_at, table_name""",
}
DUCK = {
    "trc_etl_partition_log": "SELECT * FROM trc.etl_partition_log ORDER BY loaded_at, event_month",
    "trc_etl_load_log": "SELECT * FROM trc.etl_load_log ORDER BY loaded_at",
    "trc_fact_rows_by_label": """SELECT 'fact_sensor_reading' fact, loaded_batch, count(*) n FROM trc.fact_sensor_reading GROUP BY ALL
                                 UNION ALL SELECT 'fact_shipment_traceability', loaded_batch, count(*) FROM trc.fact_shipment_traceability GROUP BY ALL
                                 UNION ALL SELECT 'fact_excursion_event', loaded_batch, count(*) FROM trc.fact_excursion_event GROUP BY ALL
                                 ORDER BY 1, 2""",
    "trc_dim_counts": """SELECT 'dim_device' d, count(*) n FROM trc.dim_device UNION ALL SELECT 'dim_vehicle', count(*) FROM trc.dim_vehicle
                         UNION ALL SELECT 'dim_reading_profile', count(*) FROM trc.dim_reading_profile
                         UNION ALL SELECT 'dim_excursion_profile', count(*) FROM trc.dim_excursion_profile""",
}


def main(stage: str) -> None:
    out = ROOT / "docs" / "evidence" / "p3" / stage
    out.mkdir(parents=True, exist_ok=True)
    with psycopg2.connect(config.PG_DSN, options="-c timezone=UTC") as c:
        for name, sql in PG.items():
            pd.read_sql(sql, c).to_csv(out / f"{name}.csv", index=False)
    with duck(read_only=True) as con:
        for name, sql in DUCK.items():
            con.execute(sql).df().to_csv(out / f"{name}.csv", index=False)
    with psycopg2.connect(config.PG_DSN.rsplit("/", 1)[0] + "/airflow") as c:
        pd.read_sql("""SELECT ti.dag_id, ti.run_id, dr.state AS run_state, ti.task_id, ti.map_index, ti.state,
                              round(extract(epoch FROM ti.end_date - ti.start_date)::numeric, 2) AS duration_s, ti.try_number,
                              dr.run_type, dr.start_date AS run_start
                       FROM task_instance ti JOIN dag_run dr ON dr.dag_id = ti.dag_id AND dr.run_id = ti.run_id
                       ORDER BY dr.start_date, ti.start_date""", c).to_csv(out / "airflow_task_states.csv", index=False)
    print("evidence ->", out.relative_to(ROOT))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "manual")
