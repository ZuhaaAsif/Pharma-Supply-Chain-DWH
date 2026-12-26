"""Writes docs/report_latex_ier/numbers.tex + tables.tex from the live run (bi_inv.*, ops.*, DuckDB inv mart),
so every number in the Phase-2 report comes from the pipeline, not from hand-typing.

    python scripts/reports/build_ier_report_numbers.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import psycopg2

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from pipeline import config  # noqa: E402
from pipeline.db import duck  # noqa: E402

OUT = ROOT / "docs" / "report_latex_ier"
PG = psycopg2.connect(config.PG_DSN)


def q(sql: str) -> pd.DataFrame:
    with PG.cursor() as cur:
        cur.execute(sql)
        return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])


def n0(v) -> str:
    return f"{float(v):,.0f}".replace(",", "{,}")


def money(v) -> str:
    v = float(v)
    return f"\\${v / 1e6:.2f}\\,M" if abs(v) >= 1e6 else (f"\\${v / 1e3:.1f}\\,k" if abs(v) >= 1e3 else f"\\${v:.0f}")


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    log = q("SELECT * FROM bi_inv.refresh_log ORDER BY refresh_no")
    k = q("SELECT refresh_no, kpi, value FROM bi_inv.kpi_history WHERE segment = 'All'")
    kv = {(r.refresh_no, r.kpi): r.value for r in k.itertuples()}
    names = {0: "Base", 1: "One", 2: "Two"}
    cmds = []
    for r in log.itertuples():
        s = names[r.refresh_no]
        cmds += [(f"SnapRows{s}", n0(r.snapshot_rows)), (f"ShipRows{s}", n0(r.shipment_rows)),
                 (f"ProdRows{s}", n0(r.production_rows)), (f"Through{s}", str(r.data_through)),
                 (f"PublishSec{s}", f"{r.publish_seconds:.1f}")]
        g = lambda kpi: kv.get((r.refresh_no, kpi), 0) or 0
        cmds += [(f"OnHand{s}", n0(g("stock_on_hand_packs"))), (f"StockValue{s}", money(g("stock_value_usd"))),
                 (f"Stockout{s}", n0(g("stockout_pairs"))), (f"BelowSafety{s}", n0(g("below_safety_pairs"))),
                 (f"Overstock{s}", n0(g("overstock_pairs"))), (f"Healthy{s}", n0(g("healthy_pairs"))),
                 (f"AtRisk{s}", money(g("at_risk_value_90d"))), (f"Exp{s}", n0(g("packs_expiring_90d"))),
                 (f"FefoWms{s}", f"{g('fefo_wms_pct_latest_quarter'):.1f}\\%"),
                 (f"FefoStrict{s}", f"{g('fefo_strict_pct_latest_quarter'):.1f}\\%"),
                 (f"Cover{s}", f"{g('median_days_of_cover'):.0f}"), (f"Expired{s}", n0(g("expired_packs_latest_quarter")))]
    f = q("""SELECT round(100.0 * sum(flag_compliant_lot_days) / sum(pick_lot_days), 1) wms,
                    round(100.0 - 100.0 * sum(strict_violation_lot_days) / sum(pick_lot_days), 1) strict,
                    sum(pick_lot_days) picks FROM bi_inv.fefo_monthly""").iloc[0]
    cmds += [("FefoWmsAll", f"{f.wms}\\%"), ("FefoStrictAll", f"{f.strict}\\%"), ("PickDays", n0(f.picks))]
    worst = q("""SELECT warehouse_name, round(100.0 - 100.0 * sum(strict_violation_lot_days) / sum(pick_lot_days), 1) s
                 FROM bi_inv.fefo_monthly GROUP BY 1 ORDER BY 2 LIMIT 1""").iloc[0]
    best = q("""SELECT warehouse_name, round(100.0 - 100.0 * sum(strict_violation_lot_days) / sum(pick_lot_days), 1) s
                FROM bi_inv.fefo_monthly GROUP BY 1 ORDER BY 2 DESC LIMIT 1""").iloc[0]
    cmds += [("FefoWorstWh", worst.warehouse_name), ("FefoWorst", f"{worst.s}\\%"),
             ("FefoBestWh", best.warehouse_name), ("FefoBest", f"{best.s}\\%")]
    gen = q("""SELECT refresh_label, source_key, rows_generated, malformed_injected, round(growth_factor::numeric, 3) g
               FROM ops.oversampling_log WHERE refresh_label IN ('refresh_03_2026Q3', 'refresh_04_2026Q4')
               AND id IN (SELECT max(id) FROM ops.oversampling_log GROUP BY refresh_label, source_key)""")
    rej = q("""SELECT batch_label, source_key, count(*) n FROM staging.rejects
               WHERE batch_label IN ('refresh_03_2026Q3', 'refresh_04_2026Q4') GROUP BY 1, 2""")
    with duck(read_only=True) as con:
        parts = con.execute("SELECT count(*), round(avg(duration_s), 3) FROM inv.etl_partition_log").fetchone()
        dims = con.execute("""SELECT (SELECT count(*) FROM inv.dim_warehouse WHERE warehouse_sk > 0),
                                     (SELECT count(*) FROM inv.dim_storage_zone WHERE zone_sk > 0),
                                     (SELECT count(*) FROM inv.dim_batch WHERE batch_sk > 0),
                                     (SELECT count(*) FROM inv.dim_batch WHERE is_inferred AND batch_sk > 0),
                                     (SELECT count(*) FROM inv.dim_inventory_profile WHERE profile_sk > 0),
                                     (SELECT count(*) FROM inv.agg_stock_daily)""").fetchone()
        imb = con.execute("""WITH l AS (SELECT * FROM inv.agg_stock_daily WHERE snapshot_date = (SELECT max(snapshot_date) FROM inv.agg_stock_daily))
            SELECT (SELECT count(DISTINCT a.medicine_id) FROM l a JOIN l b ON a.medicine_id = b.medicine_id AND a.warehouse_id <> b.warehouse_id
                    WHERE a.stock_status IN ('Stockout', 'Below safety') AND b.stock_status = 'Overstock'),
                   (SELECT count(DISTINCT medicine_id) FROM l WHERE stock_status IN ('Stockout', 'Below safety'))""").fetchone()
    cmds += [("Partitions", n0(parts[0])), ("PartitionSec", f"{parts[1]}"), ("DimWh", n0(dims[0])), ("DimZone", n0(dims[1])),
             ("DimBatch", n0(dims[2])), ("ImbalanceSkus", n0(imb[0])), ("ShortSkus", n0(imb[1])), ("DimInferred", n0(dims[3])), ("DimProfile", n0(dims[4])), ("AggDaily", n0(dims[5]))]
    qp = q("""SELECT query_name,
                     percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE variant = 'baseline') b,
                     percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE variant = 'optimized') o,
                     count(*) n, count(*) FILTER (WHERE status = 'FAILED') failed
              FROM ops.query_log WHERE dashboard LIKE 'IER%%' GROUP BY 1 ORDER BY 1""")
    cmds += [("QueryExec", n0(qp.n.sum())), ("QueryFailed", n0(qp.failed.sum())),
             ("QueryMaxMs", f"{max(qp.b.max(), qp.o.max()):.0f}")]
    (OUT / "numbers.tex").write_text("% generated by scripts/reports/build_ier_report_numbers.py - do not edit\n" +
                                     "".join(f"\\newcommand{{\\{c}}}{{{v}}}\n" for c, v in cmds), encoding="utf-8")

    # ---------------------------------------------------------------- tables
    t = []
    piv = gen.pivot_table(index="source_key", columns="refresh_label", values="rows_generated", aggfunc="sum")
    gf = gen.pivot_table(index="source_key", columns="refresh_label", values="g", aggfunc="first")
    rj = (rej.pivot_table(index="source_key", columns="batch_label", values="n", aggfunc="sum").fillna(0)
          if len(rej) else pd.DataFrame())
    t.append("\\newcommand{\\GenTable}{\\begin{tabular}{@{}lrrrrr@{}}\\toprule File & 2026Q3 rows & growth & 2026Q4 rows & growth & rejected (Q3/Q4)\\\\\\midrule")
    order = ["master", "manufacturing", "delivery", "warehouse", "sales", "hospital_demand", "iot"]
    for key in order:
        if key not in piv.index:
            continue
        r3, r4 = piv.loc[key].get("refresh_03_2026Q3", 0), piv.loc[key].get("refresh_04_2026Q4", 0)
        g3, g4 = gf.loc[key].get("refresh_03_2026Q3", 0), gf.loc[key].get("refresh_04_2026Q4", 0)
        j3 = int(rj.loc[key].get("refresh_03_2026Q3", 0) or 0) if key in rj.index else 0
        j4 = int(rj.loc[key].get("refresh_04_2026Q4", 0) or 0) if key in rj.index else 0
        bold = key in ("manufacturing", "delivery", "warehouse")
        nm = config.SOURCES[key].file.replace("_", "\\_")
        nm = f"\\textbf{{{nm}}}" if bold else nm
        t.append(f"{nm} & {n0(r3)} & {g3:.3f} & {n0(r4)} & {g4:.3f} & {j3} / {j4}\\\\")
    t.append("\\bottomrule\\end{tabular}}")
    t.append("\\newcommand{\\QueryTable}{\\begin{tabular}{@{}lrrr@{}}\\toprule Query (widget) & baseline ms & optimized ms & speed-up\\\\\\midrule")
    for r in qp.itertuples():
        b = "--" if pd.isna(r.b) else f"{r.b:.1f}"
        o = "--" if pd.isna(r.o) else f"{r.o:.1f}"
        sp = "--" if pd.isna(r.b) or pd.isna(r.o) else f"{r.b / r.o:.1f}$\\times$"
        t.append(f"\\texttt{{{r.query_name.replace('_', chr(92) + '_')}}} & {b} & {o} & {sp}\\\\")
    t.append("\\bottomrule\\end{tabular}}")
    (OUT / "tables.tex").write_text("% generated by scripts/reports/build_ier_report_numbers.py - do not edit\n" + "\n".join(t) + "\n",
                                    encoding="utf-8")
    print("wrote numbers.tex (", len(cmds), "macros ) and tables.tex")


if __name__ == "__main__":
    main()
