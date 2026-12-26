"""Narration + picture for Milestone.5.CON.Video (Phase 4 bonus; exported as docs/video_scripts/VIDEO_SCRIPT_P4.md).
`image` = real screenshot from the running stack (scripts/dashboards/capture_screens.py <stage> --phase 4) or a diagram;
`crop` = (left, top, right, bottom) in screenshot pixels (1920-wide full-page captures).
Record your own voice as recordings/p4/1.m4a ... 15.m4a to replace the computer voice.
    python scripts/video/build_video_m2.py --phase4"""
P4 = "docs/dashboards/p4"
R2, R1, R0 = f"{P4}/r2", f"{P4}/r1", f"{P4}/base"

SCENES = [
    dict(key="title", title="Phase 4: Enterprise Fact Constellation", step="Intro",
         card=["# Pharma Cold-Chain DWH + BI",
               "Phase 4 (bonus): Enterprise Fact Constellation & 360-degree Inventory Intelligence",
               "One constellation over the SDI, IER and TRC marts  ·  one replenishment plan per refresh",
               "Master workflow · cross-mart sensors · SLA deadlines · retries · multi-threaded 24/7 simulator",
               "Base plan (to Jun 2027), refreshed twice: 2027Q3 (real-time), 2027Q4 (batch)",
               "Zuhaa Asif (29169)  ·  Kashaf Saleem (29175)"],
         say="Assalam o alaikum. This is our Phase 4 bonus demo. Three marts each answer part of the inventory question. "
             "Phase 4 joins them into one enterprise fact constellation and answers the whole question: how much of each "
             "medicine should be where, and what must happen today so nothing runs out and nothing expires on the shelf."),
    dict(key="constellation", title="One constellation, conformed dimensions", step="Design",
         image="docs/diagrams/p4_constellation.png",
         say="The outer facts belong to the three marts: sales and hospital demand, stock and inbound, sensor readings and "
             "excursions. In the centre are the new constellation facts. A weekly inventory position at warehouse, medicine "
             "and week grain, a lot expiry forecast, the replenishment plan, and a monthly enterprise summary. They meet only "
             "through the conformed date, medicine and warehouse dimensions."),
    dict(key="model", title="The replenishment model", step="Design",
         card=["# Per warehouse x medicine, every refresh",
               "Demand d = IER outbound run-rate (8 wk) x SDI trend signal (hospital + sales, clipped 0.8 - 1.3)",
               "Lead time = production order -> release + plant -> warehouse transit (measured, with its spread)",
               "ABC service level: A 98% (z 2.05) · B 95% (z 1.65) · C 90% (z 1.28)",
               "SS = z·sqrt(LT·sd_d² + d²·sd_LT²)   ROP = d·LT + SS   S = d·(LT + R) + SS",
               "FEFO expiry forecast (180 days) · QA hold: last 14 days or cold-chain reject",
               "Greedy transfers: donors never drop below S · then Expedite / Transfer / Order / Markdown / Reduce / OK"],
         say="For every warehouse and medicine we compute safety stock, re-order point and order-up-to level. Demand is the "
             "outbound run rate, adjusted by the sales and hospital trends from Phase 1. Lead time is measured from production "
             "and transit. The service level comes from the ABC class. Lots are burnt down first-expiry-first to forecast "
             "waste, surplus is transferred before anything is bought, and every line gets one action and a priority."),
    dict(key="master", title="Master orchestrated workflow", step="Data engineering",
         image="docs/diagrams/p4_master_workflow.png",
         say="One master DAG runs the whole enterprise refresh. It starts daily, or when all three mart BI assets change, or "
             "by hand with a refresh id and a mode. It triggers either the real-time simulator or the batch oversampler. "
             "Three cross-mart sensors in reschedule mode wait until every mart has published the same refresh. Then it "
             "builds, reconciles, times the query layer, publishes to Grafana and checks its SLAs."),
    dict(key="grid", title="The master run in Airflow", step="Data engineering",
         image=f"{R2}/airflow_master_grid.png",
         say="Here is the grid. Seven master runs succeeded, about twenty minutes each including the marts they wait for. "
             "Every DuckDB task shares a pool of size one, because DuckDB allows one writer. Two reconciliation steps prove "
             "the constellation does not double count, and that Grafana's copy equals the warehouse, row for row."),
    dict(key="sim", title="Multi-threaded 24/7 real-time simulator", step="Data engineering",
         card=["# con_realtime_simulator",
               "Clock thread: one simulated week per tick (13 ticks = one quarter)",
               "5 producer threads, in step at a barrier: manufacturing · shipments · warehouse · sales · IoT",
               "Batch domains -> atomic slices in the landing zone (picked up by the Phase-1 file watcher)",
               "IoT -> streamed LIVE to the ingest API in micro-batches",
               "Refresh 1: 13 ticks, 64 slices, 58,510 rows in under 10 minutes, 0 failures",
               "Every slice -> ops.simulator_event (rows, seconds, events / s per thread)"],
         say="Refresh one was not loaded as a batch. The simulator replays the quarter on a clock: one thread advances one "
             "week per tick, and five producer threads, one per business domain, write that week at the same time. They meet "
             "at a barrier, so all domains stay on the same date. Sensor readings stream live to the API. Fifty eight "
             "thousand rows arrived in under ten minutes, with no failures."),
    dict(key="hero", title="360-degree Inventory Intelligence Dashboard", step="Business intelligence",
         image=f"{R2}/con_1_360.png", crop=(0, 0, 1920, 775),
         say="This is the 360 dashboard after refresh two. The pixel-art banner follows the mood of the plan. The base plan "
             "was in alert, with twenty eight percent of lines at priority one; it is now in watch, at nineteen percent. "
             "The cards give the plan in one line: order value one point seven million dollars, eighteen expedite lines, "
             "seventy nine thousand packs transferred, and four hundred eighty one thousand dollars of forecast waste."),
    dict(key="pulse", title="Enterprise pulse", step="Business intelligence",
         image=f"{R2}/con_1_360.png", crop=(0, 770, 1920, 1470),
         say="The pulse row is the monthly enterprise summary across five years: turns against days of inventory, fill rate "
             "against stock-outs, value at risk, sales and margin against stock value, and the excursions and rejects from the "
             "cold chain. These charts mix three marts, but each reads a single summary table."),
    dict(key="actions", title="Action board: the answer to the inventory problem", step="Business intelligence",
         image=f"{R2}/con_1_360.png", crop=(0, 1465, 1920, 2250),
         say="The action board is the answer. Lines by action, then the priority queue, sorted so the first row is the first "
             "phone call: which medicine, at which warehouse, below its re-order point, and how much to order. Below are the "
             "action mix per warehouse and safety stock against position by ABC class."),
    dict(key="supply", title="Supply, demand and expiry", step="Business intelligence",
         image=f"{R2}/con_1_360.png", crop=(0, 2240, 1920, 3610),
         say="The supply row shows outbound against receipts against demand, days of cover by warehouse, the demand signal "
             "from sales and hospital trends, and availability. The expiry row forecasts waste per week, lists the lots that "
             "will expire before they sell, and shows the cold-chain exposure of the stock we hold."),
    dict(key="refresh", title="Refreshed twice: what changed", step="Business intelligence",
         image=f"{R2}/con_1_360.png", crop=(0, 3605, 1920, 4180),
         say="The last row compares the plans. Expedite lines fell from twenty one to eighteen. The QA hold cleared. Refresh "
             "two, the batch quarter, added transfers, nineteen lines instead of sixteen, and cut forecast waste from six "
             "hundred five thousand to four hundred eighty one thousand dollars. Every refresh adds a column and a log row."),
    dict(key="de", title="Unified DE Observability Dashboard", step="Data engineering",
         image=f"{R2}/con_2_de.png", crop=(0, 0, 1920, 1470),
         say="The second dashboard watches the platform itself, all four phases in one place: pipeline runs by DAG, tasks per "
             "hour, the master task log with the refresh it carried, retries and SLA counters."),
    dict(key="sla", title="SLA deadlines, task SLAs and retries", step="Data engineering",
         image=f"{R2}/con_2_de.png", crop=(0, 1465, 1920, 2170),
         say="SLAs work on two levels. Every DAG has an Airflow three deadline alert. At first no alert ever fired: each "
             "container had its own encryption key, so the triggerer could not read the callback. With one shared key, our "
             "fire drill DAG, which sleeps past a one minute deadline, now logs a deadline miss with its run id. Each task is "
             "also checked against its target, thirty checks, zero breaches, and every retry is logged."),
    dict(key="query", title="Multi-fact join optimisation", step="Data engineering",
         image=f"{R2}/con_2_de.png", crop=(0, 2160, 1920, 2910),
         say="Simulator throughput per thread is plotted live. And every 360 widget is timed twice: drilling across the raw "
             "facts of three marts, and reading the constellation. Aggregate-then-join, a common grain snapshot, integer keys "
             "and a monthly summary make it six point three times faster overall, twenty eight times for the KPI trend."),
    dict(key="end", title="Summary", step="Wrap-up",
         card=["# What Phase 4 adds",
               "Enterprise fact constellation over 3 marts, reconciled to the source facts",
               "One replenishment plan per refresh: SS / ROP / S, FEFO waste, transfers, priority actions",
               "Master workflow: cross-mart sensors, size-1 DuckDB pool, retries, deadline + task SLAs",
               "Multi-threaded 24/7 simulator (refresh 1) and batch oversampling (refresh 2)",
               "360 Inventory Intelligence + Unified DE Observability dashboards (pixel art, mood-aware)",
               "Report: Milestone.5.CON.Report.pdf  ·  workbook: Milestone.5.CON.Excel.xlsx"],
         say="To sum up: one constellation over the three marts, one plan per refresh that tells each warehouse what to do "
             "today, a master workflow with sensors, retries and SLAs, and a multi-threaded simulator that feeds it in real "
             "time. The report and the Excel workbook have every number. Thank you."),
]
