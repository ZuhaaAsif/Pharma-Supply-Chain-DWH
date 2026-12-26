"""
Removes ONE refresh (batch label) from every layer, so it can be regenerated and reloaded cleanly - the DWH equivalent
of reverting a bad load. Run with the Airflow DAGs paused (nothing may write to DuckDB meanwhile).

    python scripts/maintenance/rollback_refresh.py refresh_04_2026Q4 [--yes]

  Postgres  ods.raw_* / staging.stg_* / staging.rejects / ops.* load logs / ops.file_registry (so the watcher
            re-accepts the regenerated files) / bi + bi_inv history rows of that refresh
  DuckDB    SDI mart: facts of the label, SCD-2 medicine versions it created (previous versions re-opened),
            monthly aggregates of its months, watermarks re-pointed to the remaining staging rows
            inv mart: facts and new batches of the label, partition log, watermarks
  ops.pipeline_run is an audit trail and is kept.
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from pipeline import config  # noqa: E402
from pipeline.db import duck, pg  # noqa: E402


def main(label: str) -> None:
    rid = int(label.split("_")[1])
    phase2_no = max(0, rid - (config.PHASE2_FIRST_REFRESH - 1))
    out = {}
    with pg() as c, c.cursor() as cur:                     # one transaction
        for key, src in config.SOURCES.items():
            for t in (f"ods.raw_{src.table}", f"staging.stg_{src.table}"):
                cur.execute(f"DELETE FROM {t} WHERE _batch_label = %s", (label,))
                out[t] = cur.rowcount
        for t, col in (("staging.rejects", "batch_label"), ("ops.batch_load_log", "batch_label"),
                       ("ops.file_registry", "batch_label"), ("ops.oversampling_log", "refresh_label"),
                       ("ops.query_log", "batch_label"), ("ops.storage_snapshot", "batch_label"),
                       ("ops.stream_batch_log", "batch_label")):
            cur.execute(f"DELETE FROM {t} WHERE {col} = %s", (label,))
            out[t] = cur.rowcount
        for t in ("bi.refresh_log", "bi.kpi_history", "bi.top_movers_history"):
            cur.execute(f"DELETE FROM {t} WHERE refresh_no = %s", (rid,))
            out[t] = cur.rowcount
        if phase2_no:
            for t in ("bi_inv.refresh_log", "bi_inv.kpi_history"):
                cur.execute(f"DELETE FROM {t} WHERE refresh_no = %s", (phase2_no,))
                out[t] = cur.rowcount
        cur.execute("SELECT 'master', coalesce(max(_stg_id), 0) FROM staging.stg_master UNION ALL "
                    "SELECT 'sales', coalesce(max(_stg_id), 0) FROM staging.stg_sales UNION ALL "
                    "SELECT 'hospital_demand', coalesce(max(_stg_id), 0) FROM staging.stg_hospital_demand UNION ALL "
                    "SELECT 'manufacturing', coalesce(max(_stg_id), 0) FROM staging.stg_manufacturing UNION ALL "
                    "SELECT 'delivery', coalesce(max(_stg_id), 0) FROM staging.stg_delivery UNION ALL "
                    "SELECT 'warehouse', coalesce(max(_stg_id), 0) FROM staging.stg_warehouse")
        marks = dict(cur.fetchall())
    start = config.REFRESHES[rid]["start"]
    with duck() as con:
        con.execute("BEGIN TRANSACTION")
        try:
            for t in ("fact_sales", "fact_hospital_demand"):
                out[f"mart.{t}"] = con.execute(f"DELETE FROM mart.{t} WHERE batch_label = ?", [label]).fetchone()[0]
            # SCD-2: drop the versions this refresh created and re-open the ones it closed
            new = [r[0] for r in con.execute("SELECT medicine_id FROM mart.dim_medicine WHERE loaded_batch = ? AND version > 1",
                                             [label]).fetchall()]
            con.execute("DELETE FROM mart.dim_medicine WHERE loaded_batch = ? AND version > 1", [label])
            for m in new:
                con.execute("""UPDATE mart.dim_medicine SET is_current = TRUE, effective_to = DATE '9999-12-31'
                               WHERE medicine_id = ? AND version = (SELECT max(version) FROM mart.dim_medicine WHERE medicine_id = ?)""",
                            [m, m])
            out["mart.dim_medicine versions removed"] = len(new)
            con.execute("DELETE FROM mart.agg_sales_monthly WHERE month_start >= ?", [start])
            con.execute("DELETE FROM mart.agg_hospital_monthly WHERE month_start >= ?", [start])
            for k in ("master", "sales", "hospital_demand"):
                con.execute("UPDATE mart.etl_watermark SET last_stg_id = ?, updated_at = current_timestamp WHERE source_key = ?",
                            [marks[k], k])
            if con.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'inv'").fetchone()[0]:
                for t in ("fact_inventory_snapshot", "fact_inbound_shipment", "fact_production_batch"):
                    out[f"inv.{t}"] = con.execute(f"DELETE FROM inv.{t} WHERE batch_label = ?", [label]).fetchone()[0]
                out["inv.dim_batch"] = con.execute(
                    "DELETE FROM inv.dim_batch WHERE updated_batch = ? AND batch_sk NOT IN "
                    "(SELECT batch_sk FROM inv.fact_inventory_snapshot UNION SELECT batch_sk FROM inv.fact_inbound_shipment)",
                    [label]).fetchone()[0]
                con.execute("DELETE FROM inv.etl_partition_log WHERE batch_labels LIKE ?", [f"%{label}%"])
                for k in ("manufacturing", "delivery", "warehouse"):
                    con.execute("UPDATE inv.etl_watermark SET last_stg_id = ?, updated_at = current_timestamp WHERE source_key = ?",
                                [marks[k], k])
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        con.execute("CHECKPOINT")
    for k, v in out.items():
        if v:
            print(f"  {k:45s} {v:>9,}")
    print(f"rolled back {label}; re-run sdi_oversampling with refresh_id {rid} to reload it")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit(__doc__)
    if "--yes" not in sys.argv:
        raise SystemExit(f"This deletes every row of {sys.argv[1]} from the DWH. Re-run with --yes to proceed.")
    main(sys.argv[1])
