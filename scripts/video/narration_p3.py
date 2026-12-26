"""Narration + picture for Milestone.4.TRC.Video (Phase 3; exported as docs/video_scripts/VIDEO_SCRIPT_P3.md).
`image` = real screenshot from the running stack (scripts/dashboards/capture_screens.py <stage> --phase 3, via run_demo_p3.py);
`fallback` = the static re-draw of the same panel queries (scripts/reports/build_trc_report_figures.py), used until the real
screenshot exists. Record your own voice as recordings/p3/1.m4a ... 14.m4a to replace the computer voice."""
P3, PV = "docs/dashboards/p3", "docs/dashboards/p3/preview"

SCENES = [
    dict(key="title", title="Phase 3: End-to-End Traceability & Cold-Chain", step="Intro",
         card=["# Pharma Cold-Chain DWH + BI", "Phase 3: End-to-End Traceability & Cold-Chain Performance mart",
               "2-minute micro-batches, dynamic range validation, excursion heatmaps, carrier OTIF & freight",
               "Base load (history to Dec 2026), refreshed twice: 2027Q1, 2027Q2",
               "Zuhaa Asif (29169)  ·  Kashaf Saleem (29175)"],
         say="Assalam o alaikum. This is our Phase 3 demo. Phase 3 is about regulatory compliance: is every batch kept "
             "inside its temperature limits from the plant to the warehouse, are we alerted when it is not, and how "
             "well do our carriers deliver. We show the mart being refreshed twice."),
    dict(key="flow", title="A speed layer and a batch layer", step="Design",
         image="docs/diagrams/p3_refresh_flow.png",
         say="We added three DAGs. The micro-batch DAG runs every two minutes on the streamed sensor readings, in Postgres, "
             "so it never waits for the DuckDB writer. When it has caught up it emits an asset. The traceability mart DAG runs "
             "when both the inventory mart and this speed layer have new data, and a BI DAG publishes it to Grafana."),
    dict(key="star", title="Four facts on conformed dimensions", step="Design",
         image="docs/diagrams/p3_star_schema.png",
         say="The mart has a reading fact, an hourly thermal exposure snapshot, an accumulating excursion fact, and a shipment "
             "traceability fact that links batch, plant, carrier, vehicle and warehouse. Medicine and date come from Phase 1, "
             "warehouse, zone, carrier and batch from Phase 2. Vehicle is derived, because the data has no fleet master."),
    dict(key="stream", title="Dynamic range validation, stateful episodes", step="Stream processing",
         card=["# What every 2-minute micro-batch does",
               "Limit = strictest medicine the logger protects (zone: SKUs stocked there; vehicle: SKUs on its shipment)",
               "Per-logger state carried between micro-batches -> one excursion, even across runs",
               "Each reading covers the minutes since the previous one (zones 3 h, vehicles 1 h)",
               "Hourly exposure upserted: breach minutes, degree-minutes, mean kinetic temperature",
               "Severity: Critical > 2 C or 6 h · Major > 1 C or 2 h · Minor",
               "All writes + watermark in ONE transaction: a retry never double counts"],
         say="Each reading is checked against the medicine it protects, not the number the device sends. A zone logger gets "
             "the strictest range of the medicines stocked there, a vehicle logger the strictest range on its shipment. "
             "Logger state is kept between micro-batches, so an excursion that spans two runs stays one episode."),
    dict(key="de", title="Micro-batches in the streaming DE dashboard", step="Data engineering",
         image=f"{P3}/r2/de_2_stream.png", fallback=f"{PV}/r2_de.png",
         say="The streaming dashboard now has the second hop. The base backfill of four hundred thousand readings drained in "
             "bounded twenty thousand reading steps, at about fourteen thousand readings per second. Each refresh quarter took "
             "two micro-batches, with breaches and new episodes counted per run."),
    dict(key="base_overview", title="Base load: cold-chain overview", step="Base load  ·  data to 31 Dec 2026",
         image=f"{P3}/base/trc_0_overview.png", fallback=f"{PV}/base_overview.png",
         say="The base load is all history to December twenty twenty six. In its newest quarter OTIF was eighty percent, "
             "freight cost thirty one cents per pack, and there were thirty three zone excursions, but no in-transit "
             "excursion at all. The instructor data has none."),
    dict(key="base_a", title="A: live heatmaps, base load", step="Base load",
         image=f"{P3}/base/trc_A_heatmaps.png", fallback=f"{PV}/base_A.png",
         say="Every heatmap cell is the share of the medicine's tolerance band used: zero is the centre of the band, one "
             "hundred is the limit, red is an excursion. So two to eight degree zones and fifteen to twenty five degree zones "
             "read on one scale. Rows are zones in six hour buckets, and vehicles by hour on the road."),
    dict(key="r1_trigger", title="Refresh 1: one trigger, generator v2", step="Refresh 1  ·  2027Q1",
         card=["# Refresh 1 = 2027Q1:  sdi_oversampling {\"refresh_id\": 5}",
               "IoT generator v2: whole logger trajectories, a new logger for every new shipment",
               "Injected scenarios with ground truth: 5 reefer failures, 3 HVAC faults, 1 humidity fault",
               "Assets start ingestion, the SDI and inventory marts; micro-batches catch up; the mart and BI follow"],
         say="For refresh one we trigger only the oversampling DAG. Our new IoT generator replays whole logger trajectories, "
             "and injects cold-chain scenarios as ground truth: five reefer failures, three HVAC faults and one humidity "
             "fault. Everything downstream starts by itself."),
    dict(key="r1_a", title="A after refresh 1: excursions appear", step="Refresh 1",
         image=f"{P3}/r1/trc_A_heatmaps.png", fallback=f"{PV}/r1_A.png",
         say="After refresh one the injected faults show up as red cells, within one micro-batch of reaching staging. All "
             "nine scenarios were detected. Five shipments had in-transit excursions, so monitored shipments intact fell from "
             "one hundred percent to ninety six."),
    dict(key="r2_a", title="A after refresh 2: the live window", step="Refresh 2  ·  2027Q2",
         image=f"{P3}/r2/trc_A_heatmaps.png", fallback=f"{PV}/r2_A.png",
         say="Refresh two is the second quarter of twenty twenty seven. The live window shows the last week of June: an HVAC "
             "fault in an ambient zone of the Northeast distribution center, and two reefer failures on the road. Six of six scenarios were found, "
             "so detection recall over both refreshes is one hundred percent."),
    dict(key="r2_b", title="B: carrier OTIF and freight cost efficiency", step="Refresh 2",
         image=f"{P3}/r2/trc_B_carriers.png", fallback=f"{PV}/r2_B.png",
         say="Dashboard B shows a service versus cost trade off. MedExpress Air is the most reliable carrier, ninety one and "
             "a half percent OTIF, and the most expensive, fifty six cents per pack. Road costs about eighteen cents. Most "
             "OTIF failures are handling damage and quantity shortage, in full problems, not lateness."),
    dict(key="r2_c", title="C: end-to-end traceability", step="Refresh 2",
         image=f"{P3}/r2/trc_C_traceability.png", fallback=f"{PV}/r2_C.png",
         say="Dashboard C traces every shipment with an excursion back to its production batch and plant, through the vehicle "
             "and carrier, to the warehouse. Six are reject candidates and one needs QA review. Validation outcomes and the "
             "source of every logger's limits are shown too."),
    dict(key="r2_overview", title="Refreshed twice: what changed", step="Refresh 2",
         image=f"{P3}/r2/trc_0_overview.png", fallback=f"{PV}/r2_overview.png",
         say="The overview freezes the KPIs at every publish. Readings grew from three hundred ninety thousand to four "
             "hundred forty two thousand, history is only appended. OTIF went eighty, ninety one, eighty seven and a half "
             "percent. Each refresh is reconciled: speed layer equals batch layer, and serving layer equals the mart."),
    dict(key="problems", title="Problems we solved", step="Wrap-up",
         card=["# Problems and solutions",
               "Excursions spanning micro-batches  ->  per-logger state table",
               "Retries double counting  ->  one transaction per micro-batch incl. the watermark",
               "DuckDB single writer  ->  speed layer only in Postgres",
               "No in-transit excursions, broken v1 IoT series  ->  generator v2 + injected ground truth",
               "Timestamps 5 h off  ->  UTC sessions;  missed hourly rows  ->  caught by reconciliation",
               "Mart starting before IoT was processed  ->  asset AND-condition + catch-up sensor"],
         say="The main problems: an excursion spanning micro-batches, solved with a state table. Retries, solved with one "
             "transaction per micro-batch. The single DuckDB writer, solved by keeping the speed layer in Postgres. And "
             "timing between DAGs, solved with an asset condition and a sensor. Thank you."),
]
