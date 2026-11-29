# Milestone.2.SDI.BI.Video — narration script

## 1. Milestone 2: SDI Business Intelligence

Assalam o alaikum. This is our Milestone 2 demo for the pharmaceutical cold chain project. In Milestone 1 we built the Sales and Demand Intelligence data mart up to the query layer. Now we add the business intelligence layer, and we show the warehouse and the dashboards being refreshed twice.

## 2. What Milestone 2 adds: a fully automated refresh chain

Only the oversampling DAG is triggered by hand. It publishes a new quarter of data, and Airflow assets start the batch pipeline and the stream. When the mart is rebuilt, the batch DAG emits a mart asset, which starts our new DAG, S D I B I refresh. It copies the gold tables into a Postgres B I schema in one transaction, reconciles them against the mart, and Grafana re-reads them every thirty seconds.

## 3. Airflow: four DAGs chained by assets

Why a separate serving layer? DuckDB allows one writer, and that writer is Airflow. So dashboards never touch the DuckDB file. They read small, pre-aggregated tables in Postgres, and a dashboard always sees either the old refresh or the new one, never half of each.

## 4. Base load: the overview dashboard

This is the base load: the instructor data for 2023 to 2025. Every B I dashboard starts with the same freshness strip, showing which refresh you are looking at, the last sale date, when it was published, and how many rows are in the warehouse. Net revenue is five point nine seven million dollars from five hundred thousand transactions.

## 5. Dashboard A: hospital forecast vs actual

Dashboard A answers: do hospitals consume what they forecast, and where is demand going unmet? The actual to forecast ratio is one point zero one, so hospitals slightly under-forecast. The fill rate is ninety two point seven percent. Unfulfilled demand concentrates in pain and inflammatory medicines at Pacific University Hospital.

## 6. Dashboard B: channel revenue split & gross margin

Dashboard B compares retail, hospital and e-commerce. Retail brings sixty percent of revenue. But gross margin is twenty three point four percent in every channel and every disease category, so the channels differ in volume, not in profitability. The January spikes are bulk postings in the source data.

## 7. Dashboard C: fast vs slow-moving medicines

Dashboard C ranks medicines by units sold in the newest three months, within each therapeutic class. In late 2025 Levetiracetam leads. Only three of the sixty three medicines are cold chain, the insulins and semaglutide, and they are slow movers, about two percent of units.

## 8. Refresh 1: 2026 Q1 lands automatically

Now refresh one. We triggered only the oversampling DAG for 2026 quarter one. Everything else ran on its own. The freshness strip now says refresh one, data through March 2026, and twenty six thousand new transactions. The top ten list changed: Mesalazine and the proton pump inhibitors move up.

## 9. Refresh 1: new quarter appended, history kept

The warehouse is appended to, never emptied. The monthly revenue chart simply extends into 2026, and the red marker shows where refresh one started.

## 10. Refresh 2: the chain runs again

Refresh two adds 2026 quarter two. Here is the B I refresh DAG after its third run: publish, reconcile, capture query statistics, summary. All green.

## 11. Refresh 2: how the answers moved

After two refreshes the overview tells the story. Cumulative revenue grew from five point nine seven to six point four seven million. Newest quarter revenue follows last year's seasonality, lowest in spring. Unfulfilled packs per quarter rose from four hundred sixty to over one thousand, a warning for replenishment. And Bisoprolol went from slowest mover to second fastest.

## 12. Refresh 2: hospital demand pressure is rising

Dashboard A after refresh two: stockout days reached three hundred fifty eight, and the two red annotations mark both refreshes on every time axis. This is exactly what Phase 2, the inventory and replenishment mart, will address.

## 13. Measuring the BI side too

We also measure the B I layer itself. Grafana's own widget queries are counted and timed with pg stat statements and shown on the query performance dashboard from Milestone 1.

## 14. Problems we solved

Finally, the problems we hit. An Excel-damaged source file, which we repaired exactly. Ingestion workers killed by a five second health check. Airflow tasks killed on a small laptop, fixed with sized timeouts. And retries that were not idempotent, now fixed. Thank you.
