"""Narration + picture for Milestone.2.SDI.BI.Video (also exported as docs/video_scripts/VIDEO_SCRIPT_M2.md).
Every image is a real screenshot captured from the running stack after that stage (scripts/dashboards/capture_screens.py)."""
M2 = "docs/dashboards/m2"

SCENES = [
    dict(key="title", title="Milestone 2: SDI Business Intelligence", step="Intro",
         card=["# Pharma Cold-Chain DWH + BI", "Phase 1, Milestone 2: Sales & Demand Intelligence BI",
               "BI serving layer, four Grafana BI dashboards, automated refresh",
               "Data warehouse and dashboards refreshed twice: base, 2026 Q1, 2026 Q2",
               "Zuhaa Asif (29169)  ·  Kashaf Saleem (29175)"],
         say="Assalam o alaikum. This is our Milestone 2 demo for the pharmaceutical cold chain project. In Milestone 1 we built the "
             "Sales and Demand Intelligence data mart up to the query layer. Now we add the business intelligence layer, and we show "
             "the warehouse and the dashboards being refreshed twice."),
    dict(key="flow", title="What Milestone 2 adds: a fully automated refresh chain", step="Design",
         image="docs/diagrams/m2_bi_flow.png",
         say="Only the oversampling DAG is triggered by hand. It publishes a new quarter of data, and Airflow assets start the batch "
             "pipeline and the stream. When the mart is rebuilt, the batch DAG emits a mart asset, which starts our new DAG, "
             "S D I B I refresh. It copies the gold tables into a Postgres B I schema in one transaction, reconciles them against "
             "the mart, and Grafana re-reads them every thirty seconds."),
    dict(key="airflow", title="Airflow: four DAGs chained by assets", step="Base load",
         image=f"{M2}/base/airflow_bi_grid.png",
         say="Why a separate serving layer? DuckDB allows one writer, and that writer is Airflow. So dashboards never touch the DuckDB "
             "file. They read small, pre-aggregated tables in Postgres, and a dashboard always sees either the old refresh or the "
             "new one, never half of each."),
    dict(key="base_overview", title="Base load: the overview dashboard", step="Base load  ·  data through Dec 2025",
         image=f"{M2}/base/bi_0_overview.png",
         say="This is the base load: the instructor data for 2023 to 2025. Every B I dashboard starts with the same freshness strip, "
             "showing which refresh you are looking at, the last sale date, when it was published, and how many rows are in the "
             "warehouse. Net revenue is five point nine seven million dollars from five hundred thousand transactions."),
    dict(key="base_a", title="Dashboard A: hospital forecast vs actual", step="Base load",
         image=f"{M2}/base/bi_A_hospital.png",
         say="Dashboard A answers: do hospitals consume what they forecast, and where is demand going unmet? The actual to forecast "
             "ratio is one point zero one, so hospitals slightly under-forecast. The fill rate is ninety two point seven percent. "
             "Unfulfilled demand concentrates in pain and inflammatory medicines at Pacific University Hospital."),
    dict(key="base_b", title="Dashboard B: channel revenue split & gross margin", step="Base load",
         image=f"{M2}/base/bi_B_channel.png",
         say="Dashboard B compares retail, hospital and e-commerce. Retail brings sixty percent of revenue. But gross margin is "
             "twenty three point four percent in every channel and every disease category, so the channels differ in volume, "
             "not in profitability. The January spikes are bulk postings in the source data."),
    dict(key="base_c", title="Dashboard C: fast vs slow-moving medicines", step="Base load",
         image=f"{M2}/base/bi_C_movers.png",
         say="Dashboard C ranks medicines by units sold in the newest three months, within each therapeutic class. In late 2025 "
             "Levetiracetam leads. Only three of the sixty three medicines are cold chain, the insulins and semaglutide, and they "
             "are slow movers, about two percent of units."),
    dict(key="r1_overview", title="Refresh 1: 2026 Q1 lands automatically", step="Refresh 1  ·  data through Mar 2026",
         image=f"{M2}/r1/bi_0_overview.png",
         say="Now refresh one. We triggered only the oversampling DAG for 2026 quarter one. Everything else ran on its own. The "
             "freshness strip now says refresh one, data through March 2026, and twenty six thousand new transactions. The "
             "top ten list changed: Mesalazine and the proton pump inhibitors move up."),
    dict(key="r1_b", title="Refresh 1: new quarter appended, history kept", step="Refresh 1",
         image=f"{M2}/r1/bi_B_channel.png",
         say="The warehouse is appended to, never emptied. The monthly revenue chart simply extends into 2026, and the red marker "
             "shows where refresh one started."),
    dict(key="r2_airflow", title="Refresh 2: the chain runs again", step="Refresh 2",
         image=f"{M2}/r2/airflow_bi_grid.png",
         say="Refresh two adds 2026 quarter two. Here is the B I refresh DAG after its third run: publish, reconcile, capture "
             "query statistics, summary. All green."),
    dict(key="r2_overview", title="Refresh 2: how the answers moved", step="Refresh 2  ·  data through Jun 2026",
         image=f"{M2}/r2/bi_0_overview.png",
         say="After two refreshes the overview tells the story. Cumulative revenue grew from five point nine seven to six point "
             "four seven million. Newest quarter revenue follows last year's seasonality, lowest in spring. Unfulfilled packs per "
             "quarter rose from four hundred sixty to over one thousand, a warning for replenishment. And Bisoprolol went from "
             "slowest mover to second fastest."),
    dict(key="r2_a", title="Refresh 2: hospital demand pressure is rising", step="Refresh 2",
         image=f"{M2}/r2/bi_A_hospital.png",
         say="Dashboard A after refresh two: stockout days reached three hundred fifty eight, and the two red annotations mark both "
             "refreshes on every time axis. This is exactly what Phase 2, the inventory and replenishment mart, will address."),
    dict(key="r2_query", title="Measuring the BI side too", step="Refresh 2",
         image=f"{M2}/r2/de_4_query.png",
         say="We also measure the B I layer itself. Grafana's own widget queries are counted and timed with pg stat statements and "
             "shown on the query performance dashboard from Milestone 1."),
    dict(key="problems", title="Problems we solved", step="Lessons",
         card=["# Problems and fixes",
               "Excel-damaged source CSV: dates and GLN keys corrupted -> exact repair script",
               "Ingestion workers killed mid-load (uvicorn 5 s health check) -> chunked COPY + longer timeout",
               "Tasks killed on an 8 GB laptop (30 s DAG import timeout) -> sized Airflow config",
               "Slow load outlived the HTTP timeout -> idempotent retries",
               "DuckDB single writer -> Postgres BI serving layer, atomic publish + reconciliation"],
         say="Finally, the problems we hit. An Excel-damaged source file, which we repaired exactly. Ingestion workers killed by "
             "a five second health check. Airflow tasks killed on a small laptop, fixed with sized timeouts. And retries that were "
             "not idempotent, now fixed. Thank you."),
]
