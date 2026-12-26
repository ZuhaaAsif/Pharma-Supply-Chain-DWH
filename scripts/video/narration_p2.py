"""Narration + picture for Milestone.3.IER.Video (Phase 2; exported as docs/video_scripts/VIDEO_SCRIPT_P2.md).
Every image is a real screenshot captured from the running stack after that stage (scripts/dashboards/capture_screens.py --phase 2)."""
P2 = "docs/dashboards/p2"

SCENES = [
    dict(key="title", title="Phase 2: Inventory, Expiry & Replenishment", step="Intro",
         card=["# Pharma Cold-Chain DWH + BI", "Phase 2: Inventory, Expiry & Replenishment data mart",
               "Stockout vs overstock, near-expiry risk, FEFO compliance",
               "Base load (history to Jun 2026), refreshed twice: 2026Q3, 2026Q4",
               "Zuhaa Asif (29169)  ·  Kashaf Saleem (29175)"],
         say="Assalam o alaikum. This is our Phase 2 demo. Phase 1 built the sales and demand mart. Phase 2 builds the "
             "inventory, expiry and replenishment mart, to cut warehouse stockouts, overstock and expiry waste, and we show "
             "it being refreshed twice."),
    dict(key="flow", title="An automated refresh chain with two new DAGs", step="Design",
         image="docs/diagrams/p2_refresh_flow.png",
         say="We trigger only the oversampling DAG. Airflow assets then start ingestion and the sales mart. When the sales "
             "mart is ready, our new DAG, I E R inventory pipeline, builds the inventory mart, and a second new DAG publishes "
             "it to a Postgres serving layer for Grafana. It also runs daily and skips itself when nothing is new."),
    dict(key="star", title="Three fact types, conformed dimensions", step="Design",
         image="docs/diagrams/p2_star_schema.png",
         say="The mart has one fact of each classic type. A periodic snapshot of every warehouse lot on every day. An "
             "accumulating snapshot for production orders. A transaction fact for inbound shipments. The medicine and date "
             "dimensions are conformed with Phase 1, so stock is valued with the price version valid on that day."),
    dict(key="airflow", title="Daily snapshot extraction in Airflow", step="Base load",
         image=f"{P2}/base/airflow_ier_grid.png",
         say="The inventory DAG loads snapshots one month partition at a time, in date order. Then it reconciles staging "
             "against the mart, times the query layer, and records storage metrics. If any count disagrees, the run fails."),
    dict(key="base_overview", title="Base load: the inventory overview", step="Base load  ·  snapshot 30 Jun 2026",
         image=f"{P2}/base/ier_0_overview.png",
         say="The base load is all history up to June 2026: one hundred forty two thousand lot day snapshots. On the last "
             "day there are five hundred sixty thousand packs on hand, worth six million dollars. Sixteen SKU warehouse "
             "pairs are out of stock and thirty four are overstocked."),
    dict(key="base_a", title="A: stockout vs overstock thresholds", step="Base load",
         image=f"{P2}/base/ier_A_stock.png",
         say="Dashboard A compares every SKU in every warehouse with thresholds from the master file: safety stock, "
             "reorder point and maximum level, from the SKU's safety days, lead time and review cycle. The grid shows the "
             "network is unbalanced. The same medicine is short in one warehouse and overstocked in another. The table "
             "below gives a suggested order for every pair under its reorder point."),
    dict(key="base_b", title="B: near-expiry risk matrix", step="Base load",
         image=f"{P2}/base/ier_B_expiry.png",
         say="Dashboard B is the expiry risk matrix: packs and value expiring within thirty, sixty and ninety days, by "
             "warehouse and therapeutic class. It also flags lots that are below the customer's minimum remaining shelf "
             "life."),
    dict(key="base_c", title="C: FEFO compliance per warehouse", step="Base load",
         image=f"{P2}/base/ier_C_fefo.png",
         say="Dashboard C scores first expired, first out. The warehouse system reports about ninety six percent. Our "
             "strict check derived from the snapshots asks something harder: was an older lot still available when a newer "
             "one was picked? That gives only about eighty eight percent."),
    dict(key="r1_overview", title="Refresh 1: 2026Q3 lands automatically", step="Refresh 1  ·  snapshot 30 Sep 2026",
         image=f"{P2}/r1/ier_0_overview.png",
         say="Refresh one. One trigger for quarter three, and everything else ran on its own. The snapshot moves to "
             "September. Stockouts fall from sixteen to eight. But the value expiring within ninety days jumps from eight "
             "thousand to two hundred sixteen thousand dollars."),
    dict(key="r1_b", title="Refresh 1: an expiry wave builds up", step="Refresh 1",
         image=f"{P2}/r1/ier_B_expiry.png",
         say="The expiry dashboard shows why. Large batches approach expiry together, and the history shows the same wave "
             "every autumn. This is the early warning window for discounts or transfers."),
    dict(key="r2_airflow", title="Refresh 2: the chain runs again", step="Refresh 2",
         image=f"{P2}/r2/airflow_ier_bi_grid.png",
         say="Refresh two adds quarter four. Here is the B I refresh DAG after its third run: publish in one transaction, "
             "reconcile with the mart, capture query statistics. All green."),
    dict(key="r2_overview", title="Refresh 2: how the answers moved", step="Refresh 2  ·  snapshot 31 Dec 2026",
         image=f"{P2}/r2/ier_0_overview.png",
         say="After two refreshes the DWH holds one hundred seventy thousand snapshots. The autumn risk turned into "
             "twenty two thousand packs written off as expired in quarter four, the biggest wave so far. Strict FEFO fell "
             "from ninety three to eighty eight percent."),
    dict(key="r2_c", title="Refresh 2: FEFO explains the waste", step="Refresh 2",
         image=f"{P2}/r2/ier_C_fefo.png",
         say="The warehouse system still reports ninety six and a half percent FEFO, so its flag hides the problem. New "
             "England Cold Chain Hub is worst at under eighty six percent. Picking new lots while old stock waits is what "
             "feeds the expiry waves."),
    dict(key="problems", title="Problems we solved", step="Wrap-up",
         card=["# Problems we solved",
               "Conformed dim_medicine broke the Phase-1 loader -> explicit column list; Airflow retry recovered the run",
               "Q4 template crossed the data boundary (fake stockouts) -> generator fix + rollback_refresh.py, reloaded",
               "Expiry dates beyond the calendar dropped lots -> dim_date extended; caught by BI reconciliation",
               "WMS FEFO flag overstated compliance -> strict FEFO derived from the snapshots",
               "DuckDB single writer -> shared pool; Grafana reads Postgres bi_inv only"],
         say="Finally, problems we solved. Adding columns to the shared medicine dimension broke the Phase 1 loader, so "
             "inserts now name their columns. A quarter four template crossed the data boundary and created fake stockouts. "
             "We fixed the generator, rolled the refresh back from every layer, and reloaded it. Thank you."),
]
