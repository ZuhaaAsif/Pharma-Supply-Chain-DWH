# Milestone.5.CON.Video — narration script

## 1. Phase 4: Enterprise Fact Constellation

Assalam o alaikum. This is our Phase 4 bonus demo. Three marts each answer part of the inventory question. Phase 4 joins them into one enterprise fact constellation and answers the whole question: how much of each medicine should be where, and what must happen today so nothing runs out and nothing expires on the shelf.

## 2. One constellation, conformed dimensions

The outer facts belong to the three marts: sales and hospital demand, stock and inbound, sensor readings and excursions. In the centre are the new constellation facts. A weekly inventory position at warehouse, medicine and week grain, a lot expiry forecast, the replenishment plan, and a monthly enterprise summary. They meet only through the conformed date, medicine and warehouse dimensions.

## 3. The replenishment model

For every warehouse and medicine we compute safety stock, re-order point and order-up-to level. Demand is the outbound run rate, adjusted by the sales and hospital trends from Phase 1. Lead time is measured from production and transit. The service level comes from the ABC class. Lots are burnt down first-expiry-first to forecast waste, surplus is transferred before anything is bought, and every line gets one action and a priority.

## 4. Master orchestrated workflow

One master DAG runs the whole enterprise refresh. It starts daily, or when all three mart BI assets change, or by hand with a refresh id and a mode. It triggers either the real-time simulator or the batch oversampler. Three cross-mart sensors in reschedule mode wait until every mart has published the same refresh. Then it builds, reconciles, times the query layer, publishes to Grafana and checks its SLAs.

## 5. The master run in Airflow

Here is the grid. Seven master runs succeeded, about twenty minutes each including the marts they wait for. Every DuckDB task shares a pool of size one, because DuckDB allows one writer. Two reconciliation steps prove the constellation does not double count, and that Grafana's copy equals the warehouse, row for row.

## 6. Multi-threaded 24/7 real-time simulator

Refresh one was not loaded as a batch. The simulator replays the quarter on a clock: one thread advances one week per tick, and five producer threads, one per business domain, write that week at the same time. They meet at a barrier, so all domains stay on the same date. Sensor readings stream live to the API. Fifty eight thousand rows arrived in under ten minutes, with no failures.

## 7. 360-degree Inventory Intelligence Dashboard

This is the 360 dashboard after refresh two. The pixel-art banner follows the mood of the plan. The base plan was in alert, with twenty eight percent of lines at priority one; it is now in watch, at nineteen percent. The cards give the plan in one line: order value one point seven million dollars, eighteen expedite lines, seventy nine thousand packs transferred, and four hundred eighty one thousand dollars of forecast waste.

## 8. Enterprise pulse

The pulse row is the monthly enterprise summary across five years: turns against days of inventory, fill rate against stock-outs, value at risk, sales and margin against stock value, and the excursions and rejects from the cold chain. These charts mix three marts, but each reads a single summary table.

## 9. Action board: the answer to the inventory problem

The action board is the answer. Lines by action, then the priority queue, sorted so the first row is the first phone call: which medicine, at which warehouse, below its re-order point, and how much to order. Below are the action mix per warehouse and safety stock against position by ABC class.

## 10. Supply, demand and expiry

The supply row shows outbound against receipts against demand, days of cover by warehouse, the demand signal from sales and hospital trends, and availability. The expiry row forecasts waste per week, lists the lots that will expire before they sell, and shows the cold-chain exposure of the stock we hold.

## 11. Refreshed twice: what changed

The last row compares the plans. Expedite lines fell from twenty one to eighteen. The QA hold cleared. Refresh two, the batch quarter, added transfers, nineteen lines instead of sixteen, and cut forecast waste from six hundred five thousand to four hundred eighty one thousand dollars. Every refresh adds a column and a log row.

## 12. Unified DE Observability Dashboard

The second dashboard watches the platform itself, all four phases in one place: pipeline runs by DAG, tasks per hour, the master task log with the refresh it carried, retries and SLA counters.

## 13. SLA deadlines, task SLAs and retries

SLAs work on two levels. Every DAG has an Airflow three deadline alert. At first no alert ever fired: each container had its own encryption key, so the triggerer could not read the callback. With one shared key, our fire drill DAG, which sleeps past a one minute deadline, now logs a deadline miss with its run id. Each task is also checked against its target, thirty checks, zero breaches, and every retry is logged.

## 14. Multi-fact join optimisation

Simulator throughput per thread is plotted live. And every 360 widget is timed twice: drilling across the raw facts of three marts, and reading the constellation. Aggregate-then-join, a common grain snapshot, integer keys and a monthly summary make it six point three times faster overall, twenty eight times for the KPI trend.

## 15. Summary

To sum up: one constellation over the three marts, one plan per refresh that tells each warehouse what to do today, a master workflow with sensors, retries and SLAs, and a multi-threaded simulator that feeds it in real time. The report and the Excel workbook have every number. Thank you.
