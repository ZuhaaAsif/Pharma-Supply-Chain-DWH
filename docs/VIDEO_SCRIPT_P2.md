# Milestone.1.IER.Video — narration script

## 1. Phase 2: Inventory, Expiry & Replenishment

Assalam o alaikum. This is our Phase 2 demo. Phase 1 built the sales and demand mart. Phase 2 builds the inventory, expiry and replenishment mart, to cut warehouse stockouts, overstock and expiry waste, and we show it being refreshed twice.

## 2. An automated refresh chain with two new DAGs

We trigger only the oversampling DAG. Airflow assets then start ingestion and the sales mart. When the sales mart is ready, our new DAG, I E R inventory pipeline, builds the inventory mart, and a second new DAG publishes it to a Postgres serving layer for Grafana. It also runs daily and skips itself when nothing is new.

## 3. Three fact types, conformed dimensions

The mart has one fact of each classic type. A periodic snapshot of every warehouse lot on every day. An accumulating snapshot for production orders. A transaction fact for inbound shipments. The medicine and date dimensions are conformed with Phase 1, so stock is valued with the price version valid on that day.

## 4. Daily snapshot extraction in Airflow

The inventory DAG loads snapshots one month partition at a time, in date order. Then it reconciles staging against the mart, times the query layer, and records storage metrics. If any count disagrees, the run fails.

## 5. Base load: the inventory overview

The base load is all history up to June 2026: one hundred forty two thousand lot day snapshots. On the last day there are five hundred sixty thousand packs on hand, worth six million dollars. Sixteen SKU warehouse pairs are out of stock and thirty four are overstocked.

## 6. A: stockout vs overstock thresholds

Dashboard A compares every SKU in every warehouse with thresholds from the master file: safety stock, reorder point and maximum level, from the SKU's safety days, lead time and review cycle. The grid shows the network is unbalanced. The same medicine is short in one warehouse and overstocked in another. The table below gives a suggested order for every pair under its reorder point.

## 7. B: near-expiry risk matrix

Dashboard B is the expiry risk matrix: packs and value expiring within thirty, sixty and ninety days, by warehouse and therapeutic class. It also flags lots that are below the customer's minimum remaining shelf life.

## 8. C: FEFO compliance per warehouse

Dashboard C scores first expired, first out. The warehouse system reports about ninety six percent. Our strict check derived from the snapshots asks something harder: was an older lot still available when a newer one was picked? That gives only about eighty eight percent.

## 9. Refresh 1: 2026Q3 lands automatically

Refresh one. One trigger for quarter three, and everything else ran on its own. The snapshot moves to September. Stockouts fall from sixteen to eight. But the value expiring within ninety days jumps from eight thousand to two hundred sixteen thousand dollars.

## 10. Refresh 1: an expiry wave builds up

The expiry dashboard shows why. Large batches approach expiry together, and the history shows the same wave every autumn. This is the early warning window for discounts or transfers.

## 11. Refresh 2: the chain runs again

Refresh two adds quarter four. Here is the B I refresh DAG after its third run: publish in one transaction, reconcile with the mart, capture query statistics. All green.

## 12. Refresh 2: how the answers moved

After two refreshes the DWH holds one hundred seventy thousand snapshots. The autumn risk turned into twenty two thousand packs written off as expired in quarter four, the biggest wave so far. Strict FEFO fell from ninety three to eighty eight percent.

## 13. Refresh 2: FEFO explains the waste

The warehouse system still reports ninety six and a half percent FEFO, so its flag hides the problem. New England Cold Chain Hub is worst at under eighty six percent. Picking new lots while old stock waits is what feeds the expiry waves.

## 14. Problems we solved

Finally, problems we solved. Adding columns to the shared medicine dimension broke the Phase 1 loader, so inserts now name their columns. A quarter four template crossed the data boundary and created fake stockouts. We fixed the generator, rolled the refresh back from every layer, and reloaded it. Thank you.
