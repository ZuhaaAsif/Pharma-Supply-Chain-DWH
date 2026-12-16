# Milestone.1.TRC.Video — narration script

## 1. Phase 3: End-to-End Traceability & Cold-Chain

Assalam o alaikum. This is our Phase 3 demo. Phase 3 is about regulatory compliance: is every batch kept inside its temperature limits from the plant to the warehouse, are we alerted when it is not, and how well do our carriers deliver. We show the mart being refreshed twice.

## 2. A speed layer and a batch layer

We added three DAGs. The micro-batch DAG runs every two minutes on the streamed sensor readings, in Postgres, so it never waits for the DuckDB writer. When it has caught up it emits an asset. The traceability mart DAG runs when both the inventory mart and this speed layer have new data, and a BI DAG publishes it to Grafana.

## 3. Four facts on conformed dimensions

The mart has a reading fact, an hourly thermal exposure snapshot, an accumulating excursion fact, and a shipment traceability fact that links batch, plant, carrier, vehicle and warehouse. Medicine and date come from Phase 1, warehouse, zone, carrier and batch from Phase 2. Vehicle is derived, because the data has no fleet master.

## 4. Dynamic range validation, stateful episodes

Each reading is checked against the medicine it protects, not the number the device sends. A zone logger gets the strictest range of the medicines stocked there, a vehicle logger the strictest range on its shipment. Logger state is kept between micro-batches, so an excursion that spans two runs stays one episode.

## 5. Micro-batches in the streaming DE dashboard

The streaming dashboard now has the second hop. The base backfill of four hundred thousand readings drained in bounded twenty thousand reading steps, at about fourteen thousand readings per second. Each refresh quarter took two micro-batches, with breaches and new episodes counted per run.

## 6. Base load: cold-chain overview

The base load is all history to December twenty twenty six. In its newest quarter OTIF was eighty percent, freight cost thirty one cents per pack, and there were thirty three zone excursions, but no in-transit excursion at all. The instructor data has none.

## 7. A: live heatmaps, base load

Every heatmap cell is the share of the medicine's tolerance band used: zero is the centre of the band, one hundred is the limit, red is an excursion. So two to eight degree zones and fifteen to twenty five degree zones read on one scale. Rows are zones in six hour buckets, and vehicles by hour on the road.

## 8. Refresh 1: one trigger, generator v2

For refresh one we trigger only the oversampling DAG. Our new IoT generator replays whole logger trajectories, and injects cold-chain scenarios as ground truth: five reefer failures, three HVAC faults and one humidity fault. Everything downstream starts by itself.

## 9. A after refresh 1: excursions appear

After refresh one the injected faults show up as red cells, within one micro-batch of reaching staging. All nine scenarios were detected. Five shipments had in-transit excursions, so monitored shipments intact fell from one hundred percent to ninety six.

## 10. A after refresh 2: the live window

Refresh two is the second quarter of twenty twenty seven. The live window shows the last week of June: an HVAC fault in an ambient zone of the Northeast distribution center, and two reefer failures on the road. Six of six scenarios were found, so detection recall over both refreshes is one hundred percent.

## 11. B: carrier OTIF and freight cost efficiency

Dashboard B shows a service versus cost trade off. MedExpress Air is the most reliable carrier, ninety one and a half percent OTIF, and the most expensive, fifty six cents per pack. Road costs about eighteen cents. Most OTIF failures are handling damage and quantity shortage, in full problems, not lateness.

## 12. C: end-to-end traceability

Dashboard C traces every shipment with an excursion back to its production batch and plant, through the vehicle and carrier, to the warehouse. Six are reject candidates and one needs QA review. Validation outcomes and the source of every logger's limits are shown too.

## 13. Refreshed twice: what changed

The overview freezes the KPIs at every publish. Readings grew from three hundred ninety thousand to four hundred forty two thousand, history is only appended. OTIF went eighty, ninety one, eighty seven and a half percent. Each refresh is reconciled: speed layer equals batch layer, and serving layer equals the mart.

## 14. Problems we solved

The main problems: an excursion spanning micro-batches, solved with a state table. Retries, solved with one transaction per micro-batch. The single DuckDB writer, solved by keeping the speed layer in Postgres. And timing between DAGs, solved with an asset condition and a sensor. Thank you.
