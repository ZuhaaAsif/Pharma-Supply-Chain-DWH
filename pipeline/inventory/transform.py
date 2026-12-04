"""
Phase 2 - staging (Postgres, silver) -> Inventory, Expiry & Replenishment mart (DuckDB schema `inv`, gold).

INCREMENTAL like the SDI mart: only staging rows above the per-source watermark (_stg_id) are pulled, so
every refresh APPENDS history (the warehouse is never emptied). The daily snapshot fact is loaded one
SnapshotDate-month partition at a time, in date order, and every partition is logged.

Order: replenishment attributes on the conformed dim_medicine -> plant / carrier / warehouse / zone ->
dim_batch (incl. inferred members) -> junk profile -> fact_production_batch (accumulating: upsert) ->
fact_inbound_shipment -> fact_inventory_snapshot (per month) -> aggregates (stock status, cover, FEFO) ->
watermarks -> gold parquet (hive-partitioned by snapshot year/month).

Derived inventory metrics (all in agg_stock_daily, warehouse x medicine x day):
  avg_daily_outbound  = trailing 28-day mean of packs shipped out of the warehouse (0 on days without stock)
  days_of_cover       = available packs / avg_daily_outbound
  safety_stock_packs  = avg_daily_outbound x SafetyStockDays                       (master file)
  reorder_point_packs = avg_daily_outbound x (SafetyStockDays + ManufacturingLeadTimeDays)
  max_stock_packs     = avg_daily_outbound x (SafetyStockDays + LeadTime + ReorderReviewCycleDays)
  stock_status        = Stockout (no available stock, demand > 0) | Below safety | Reorder | Healthy |
                        Overstock (> 2 x max level, or stock with no outbound for 28 days) |
                        On hold (stock only in quarantine, no demand) | Inactive (no stock, no demand)
  FEFO                = (1) WMS-reported: FEFOComplianceFlag of the picked lot-days, and
                        (2) STRICT, derived independently: a pick from a lot is a violation when another lot of the
                        same medicine in the same warehouse with an EARLIER expiry still had available stock at the
                        end of that day (i.e. the older stock was not exhausted first)
"""
from __future__ import annotations

import logging
import tempfile
import time
from pathlib import Path

from pipeline import config
from pipeline.db import duck, pg

log = logging.getLogger(__name__)
DDL = Path(__file__).resolve().parents[2] / "sql" / "04_inventory_mart_ddl.sql"
SOURCES = ("manufacturing", "delivery", "warehouse")
BANDS = [(1, "Expired", -100000, 0, "Critical"), (2, "1-30 days", 1, 30, "Critical"),
         (3, "31-60 days", 31, 60, "High"), (4, "61-90 days", 61, 90, "Medium"),
         (5, "91-180 days", 91, 180, "Watch"), (6, "181-365 days", 181, 365, "Low"),
         (7, "> 365 days", 366, 100000, "None")]
REPLENISHMENT_COLS = {  # master column -> new Type-1 column on the conformed mart.dim_medicine
    "safetystockdays": "safety_stock_days", "reorderreviewcycledays": "reorder_review_cycle_days",
    "manufacturingleadtimedays": "mfg_lead_time_days", "minimumremainingshelflifedays": "min_remaining_shelf_life_days",
    "standardbatchsizepacks": "standard_batch_size_packs", "maxhumiditypct": "max_humidity_pct"}
DATE_KEY = "coalesce(CAST(strftime({c}, '%Y%m%d') AS INTEGER), -1)"


def dk(col: str) -> str:
    return DATE_KEY.format(c=col)


# --------------------------------------------------------------------------- setup
def init_inv(con) -> None:
    if not con.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'mart' AND table_name = 'dim_medicine'"
                       ).fetchone()[0]:
        raise RuntimeError("conformed mart.dim_medicine / dim_date not found - run the SDI batch pipeline first")
    con.execute(DDL.read_text())
    # the conformed calendar was seeded to 2027 for sales; batch expiry dates run to ~2030 -> extend it (idempotent)
    con.execute("""
        INSERT INTO mart.dim_date
        SELECT CAST(strftime(d, '%Y%m%d') AS INTEGER), d::DATE, day(d), dayname(d), isodow(d), isodow(d) >= 6,
               weekofyear(d), month(d), monthname(d), date_trunc('month', d)::DATE, quarter(d),
               'Q' || quarter(d) || '-' || year(d), year(d), strftime(d, '%Y-%m')
        FROM range(DATE '2022-01-01', DATE '2033-01-01', INTERVAL 1 DAY) t(d)
        WHERE CAST(strftime(d, '%Y%m%d') AS INTEGER) NOT IN (SELECT date_key FROM mart.dim_date)""")
    if con.execute("SELECT count(*) FROM inv.dim_shelf_life_band").fetchone()[0] == 0:
        con.executemany("INSERT INTO inv.dim_shelf_life_band VALUES (?, ?, ?, ?, ?)", BANDS)
    unknowns = {
        "dim_warehouse": ("warehouse_sk", "(-1, 'UNKNOWN', NULL, 'Unknown', NULL, NULL, 'Unknown', NULL, NULL, NULL, NULL)"),
        "dim_storage_zone": ("zone_sk", "(-1, 'UNKNOWN', 'UNKNOWN', -1, 'Unknown', 'Unknown')"),
        "dim_plant": ("plant_sk", "(-1, 'UNKNOWN', NULL, 'Unknown')"),
        "dim_carrier": ("carrier_sk", "(-1, 'UNKNOWN', 'Unknown', 'Unknown', NULL)"),
        "dim_batch": ("batch_sk", "(-1, 'UNKNOWN', NULL, NULL, NULL, 'Unknown', 'Unknown', NULL, NULL, NULL, NULL, NULL, TRUE, NULL)"),
        "dim_inventory_profile": ("profile_sk", "(-1, 'Unknown', 'Unknown', 'U', 'U', 'U', 'U', 'UNKNOWN')"),
    }
    for t, (sk, v) in unknowns.items():
        if con.execute(f"SELECT count(*) FROM inv.{t} WHERE {sk} = -1").fetchone()[0] == 0:
            con.execute(f"INSERT INTO inv.{t} VALUES {v}")
    for col in REPLENISHMENT_COLS.values():
        typ = "DOUBLE" if col == "max_humidity_pct" else "INTEGER"
        con.execute(f"ALTER TABLE mart.dim_medicine ADD COLUMN IF NOT EXISTS {col} {typ}")


def _watermark(con, key: str) -> int:
    r = con.execute("SELECT last_stg_id FROM inv.etl_watermark WHERE source_key = ?", [key]).fetchone()
    return r[0] if r else 0


def _copy_to_duck(con, sql: str, name: str, tmpdir: str) -> int:
    path = Path(tmpdir) / f"{name}.csv"
    with pg() as c, c.cursor() as cur, open(path, "w", encoding="utf-8") as fh:
        cur.copy_expert(f"COPY ({sql}) TO STDOUT WITH CSV HEADER", fh)
    con.execute(f"CREATE OR REPLACE TEMP TABLE {name} AS SELECT * FROM read_csv('{path.as_posix()}', header=true, "
                f"sample_size=-1, all_varchar=false)")
    return con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]


def _pull(con, key: str, tmpdir: str) -> tuple[int, int]:
    wm = _watermark(con, key)
    n = _copy_to_duck(con, f"SELECT * FROM staging.stg_{config.SOURCES[key].table} WHERE _stg_id > {wm} ORDER BY _stg_id",
                      f"inc_{key}", tmpdir)
    mx = con.execute(f"SELECT coalesce(max(_stg_id), {wm}) FROM inc_{key}").fetchone()[0] if n else wm
    return n, mx


# --------------------------------------------------------------------------- dimensions
def enrich_dim_medicine(con, tmpdir: str) -> int:
    """Conformed dimension, Type-1 enrichment: the replenishment parameters of the LATEST master version
    are written to every SCD-2 version of the SKU (they are planning parameters, not history)."""
    cols = ", ".join(REPLENISHMENT_COLS)
    _copy_to_duck(con, f"SELECT DISTINCT ON (medicineid) medicineid, {cols} FROM staging.stg_master "
                       f"ORDER BY medicineid, effectivefromdate DESC", "m_rep", tmpdir)
    sets = ", ".join(f"{new} = r.{src}" for src, new in REPLENISHMENT_COLS.items())
    return con.execute(f"UPDATE mart.dim_medicine d SET {sets} FROM m_rep r WHERE d.medicine_id = r.medicineid").fetchone()[0]


def load_small_dims(con) -> None:
    # plants: name/GLN come from the delivery file, ids also from manufacturing
    con.execute("""
        CREATE OR REPLACE TEMP TABLE p_in AS
        SELECT originplantid AS plant_id, any_value(CAST(originplantgln AS VARCHAR)) gln, any_value(originplantname) nm
        FROM inc_delivery GROUP BY 1
        UNION ALL SELECT DISTINCT plantid, NULL, NULL FROM inc_manufacturing
        WHERE plantid NOT IN (SELECT originplantid FROM inc_delivery)""")
    con.execute("""UPDATE inv.dim_plant d SET plant_gln = p.gln, plant_name = p.nm
                   FROM (SELECT plant_id, any_value(gln) gln, any_value(nm) nm FROM p_in WHERE nm IS NOT NULL GROUP BY 1) p
                   WHERE d.plant_id = p.plant_id""")
    con.execute("""INSERT INTO inv.dim_plant
                   SELECT nextval('inv.seq_plant'), plant_id, gln, coalesce(nm, plant_id)
                   FROM (SELECT plant_id, max(gln) gln, max(nm) nm FROM p_in GROUP BY 1) p
                   WHERE NOT EXISTS (SELECT 1 FROM inv.dim_plant d WHERE d.plant_id = p.plant_id)""")
    con.execute("""INSERT INTO inv.dim_carrier
                   SELECT nextval('inv.seq_carrier'), carrierid, nm, tmode, tmode ILIKE '%refrigerated%' OR nm ILIKE '%cold%'
                   FROM (SELECT carrierid, any_value(carriername) nm, any_value(transportmode) tmode FROM inc_delivery GROUP BY 1) c
                   WHERE NOT EXISTS (SELECT 1 FROM inv.dim_carrier d WHERE d.carrier_id = c.carrierid)""")
    # warehouses (SCD1): identity + capacity from the snapshot file, city/state from the delivery file
    con.execute("""
        CREATE OR REPLACE TEMP TABLE wh_in AS
        SELECT w.warehouseid AS warehouse_id, any_value(CAST(w.warehousegln AS VARCHAR)) gln, any_value(w.warehousename) nm,
               max(w.warehousetotalcapacitypacks) cap, any_value(w._batch_label) lbl,
               count(DISTINCT w.storagezoneid) FILTER (WHERE w.storagezoneid LIKE '%COLD%') cold,
               count(DISTINCT w.storagezoneid) FILTER (WHERE w.storagezoneid NOT LIKE '%COLD%') amb
        FROM inc_warehouse w GROUP BY 1""")
    con.execute("""CREATE OR REPLACE TEMP TABLE wh_geo AS SELECT destinationwarehouseid AS warehouse_id,
                   any_value(destinationcity) city, any_value(destinationstate) st FROM inc_delivery GROUP BY 1""")
    con.execute("""UPDATE inv.dim_warehouse d SET city = g.city, state = g.st, census_region = mart.census(g.st)
                   FROM wh_geo g WHERE d.warehouse_id = g.warehouse_id AND d.city IS DISTINCT FROM g.city""")
    con.execute("""UPDATE inv.dim_warehouse d SET warehouse_name = w.nm, total_capacity_packs = w.cap,
                          cold_zones = greatest(d.cold_zones, w.cold), ambient_zones = greatest(d.ambient_zones, w.amb),
                          updated_batch = w.lbl
                   FROM wh_in w WHERE d.warehouse_id = w.warehouse_id""")
    con.execute("""INSERT INTO inv.dim_warehouse
                   SELECT nextval('inv.seq_warehouse'), w.warehouse_id, w.gln, w.nm, g.city, g.st,
                          coalesce(mart.census(g.st), 'Unknown'), w.cap, w.cold, w.amb, w.lbl
                   FROM wh_in w LEFT JOIN wh_geo g USING (warehouse_id)
                   WHERE NOT EXISTS (SELECT 1 FROM inv.dim_warehouse d WHERE d.warehouse_id = w.warehouse_id)""")
    con.execute("""INSERT INTO inv.dim_storage_zone
                   SELECT nextval('inv.seq_zone'), z.storagezoneid, z.warehouseid, coalesce(w.warehouse_sk, -1), z.cond,
                          CASE WHEN z.cond LIKE '2-8%' THEN 'Cold chain (2-8 C)' ELSE 'Ambient (15-25 C)' END
                   FROM (SELECT storagezoneid, any_value(warehouseid) warehouseid, any_value(storagecondition) cond
                         FROM inc_warehouse GROUP BY 1) z
                   LEFT JOIN inv.dim_warehouse w ON w.warehouse_id = z.warehouseid
                   WHERE NOT EXISTS (SELECT 1 FROM inv.dim_storage_zone d WHERE d.storage_zone_id = z.storagezoneid)""")
    con.execute("""INSERT INTO inv.dim_inventory_profile
                   SELECT nextval('inv.seq_profile'), s, a, so, ne, fe, cc, h
                   FROM (SELECT DISTINCT inventorystatus s, warehouseactivitystatus a, stockoutflag so, nearexpiryflag ne,
                                fefocomplianceflag fe, cyclecountperformedflag cc,
                                md5(concat_ws('|', inventorystatus, warehouseactivitystatus, stockoutflag, nearexpiryflag,
                                              fefocomplianceflag, cyclecountperformedflag)) h FROM inc_warehouse) n
                   WHERE NOT EXISTS (SELECT 1 FROM inv.dim_inventory_profile p WHERE p.profile_hash = n.h)""")


def load_dim_batch(con) -> dict:
    """SCD1 from manufacturing. Lots / shipments may reference a batch whose manufacturing record has not
    been loaded yet -> INFERRED member (late-arriving dimension), completed when the batch record arrives."""
    upd = con.execute("""
        UPDATE inv.dim_batch d SET manufacturing_order_id = m.manufacturingorderid, medicine_id = m.medicineid,
               plant_id = m.plantid, batch_status = m.batchstatus, quality_test_status = m.qualityteststatus,
               release_date = m.batchreleasedate, expiry_date = m.expirydate,
               shelf_life_days = datediff('day', m.batchreleasedate, m.expirydate),
               deviation_flag = m.deviationflag, deviation_category = coalesce(m.deviationcategory, 'None'),
               is_inferred = FALSE, updated_batch = m._batch_label
        FROM inc_manufacturing m WHERE d.production_batch_id = m.productionbatchid""").fetchone()[0]
    new = con.execute("""
        INSERT INTO inv.dim_batch
        SELECT nextval('inv.seq_batch'), productionbatchid, manufacturingorderid, medicineid, plantid, batchstatus,
               qualityteststatus, batchreleasedate, expirydate, datediff('day', batchreleasedate, expirydate),
               deviationflag, coalesce(deviationcategory, 'None'), FALSE, _batch_label
        FROM (SELECT * FROM inc_manufacturing QUALIFY row_number() OVER (PARTITION BY productionbatchid
                                                                          ORDER BY _stg_id DESC) = 1) m
        WHERE NOT EXISTS (SELECT 1 FROM inv.dim_batch d WHERE d.production_batch_id = m.productionbatchid)""").fetchone()[0]
    inferred = con.execute("""
        INSERT INTO inv.dim_batch
        SELECT nextval('inv.seq_batch'), b, NULL, med, NULL, 'Inferred (not yet in manufacturing)', 'Unknown', NULL,
               exp, NULL, NULL, NULL, TRUE, lbl
        FROM (SELECT productionbatchid b, any_value(medicineid) med, max(batchexpirydate) exp, any_value(_batch_label) lbl
              FROM inc_warehouse GROUP BY 1
              UNION ALL
              SELECT productionbatchid, any_value(medicineid), NULL, any_value(_batch_label) FROM inc_delivery
              WHERE productionbatchid NOT IN (SELECT productionbatchid FROM inc_warehouse) GROUP BY 1) n
        WHERE b IS NOT NULL AND NOT EXISTS (SELECT 1 FROM inv.dim_batch d WHERE d.production_batch_id = n.b)""").fetchone()[0]
    return {"batches_updated": upd, "batches_new": new, "batches_inferred": inferred}


# --------------------------------------------------------------------------- facts
def _med_join(alias: str, date_col: str) -> str:
    return (f"LEFT JOIN mart.dim_medicine m ON m.medicine_id = {alias}.medicineid "
            f"AND {date_col} BETWEEN m.effective_from AND m.effective_to")


def load_fact_production_batch(con) -> int:
    """Accumulating snapshot: a manufacturing order that arrives again (later milestones filled in) REPLACES
    its row; new orders are inserted."""
    con.execute("DELETE FROM inv.fact_production_batch WHERE manufacturing_order_id IN "
                "(SELECT manufacturingorderid FROM inc_manufacturing)")
    return con.execute(f"""
        INSERT INTO inv.fact_production_batch
        SELECT x.manufacturingorderid, coalesce(b.batch_sk, -1), coalesce(m.medicine_sk, -1), coalesce(p.plant_sk, -1),
               {dk('x.orderdate')}, {dk('x.plannedstartdate')}, {dk('x.actualstartdate')}, {dk('x.plannedcompletiondate')},
               {dk('x.actualcompletiondate')}, {dk('x.batchreleasedate')}, {dk('x.expirydate')},
               x.plannedquantitypacks, x.actualquantitypacks, x.rejectedquantitypacks, x.releasedquantitypacks, x.yieldpct,
               x.setuphours, x.runhours, x.downtimehours, x.delaydays,
               datediff('day', x.orderdate, x.batchreleasedate), datediff('day', x.plannedcompletiondate, x.actualcompletiondate),
               x.laborcostusd, x.materialcostusd, x.overheadcostusd, x.totalmanufacturingcostusd, x.costperreleasedpackusd,
               x.demandsignalsource, x.planningruntype, x.manufacturingpriority, coalesce(x.delayreason, 'None'),
               x._batch_label, current_timestamp
        FROM (SELECT * FROM inc_manufacturing QUALIFY row_number() OVER (PARTITION BY manufacturingorderid
                                                                          ORDER BY _stg_id DESC) = 1) x
        LEFT JOIN inv.dim_batch b ON b.production_batch_id = x.productionbatchid
        LEFT JOIN inv.dim_plant p ON p.plant_id = x.plantid
        {_med_join('x', 'x.orderdate')}
        ORDER BY x.orderdate""").fetchone()[0]


def load_fact_inbound_shipment(con) -> int:
    return con.execute(f"""
        INSERT INTO inv.fact_inbound_shipment
        SELECT x.shipmentid, x.shipmentlinenumber, CAST(x.sscc18 AS VARCHAR),
               coalesce(b.batch_sk, -1), coalesce(m.medicine_sk, -1), coalesce(p.plant_sk, -1), coalesce(w.warehouse_sk, -1),
               coalesce(c.carrier_sk, -1), {dk('x.dispatchdate')}, {dk('x.promiseddeliverydate')}, {dk('x.actualdeliverydate')},
               x.shippedquantitypacks, x.receivedquantitypacks, x.damagedquantitypacks, x.shortquantitypacks,
               x.distancemiles, x.transithours, datediff('day', x.dispatchdate, x.actualdeliverydate),
               datediff('day', x.promiseddeliverydate, x.actualdeliverydate),
               x.freightcostusd, x.freightcostperpackusd, x.ontimedeliveryflag, x.infulldeliveryflag, x.otifflag,
               x.temperatureexcursionflag, x.coldchainrequiredflag, x._batch_label, current_timestamp
        FROM inc_delivery x
        LEFT JOIN inv.dim_batch b ON b.production_batch_id = x.productionbatchid
        LEFT JOIN inv.dim_plant p ON p.plant_id = x.originplantid
        LEFT JOIN inv.dim_warehouse w ON w.warehouse_id = x.destinationwarehouseid
        LEFT JOIN inv.dim_carrier c ON c.carrier_id = x.carrierid
        {_med_join('x', 'x.dispatchdate')}
        ORDER BY x.dispatchdate""").fetchone()[0]


def load_fact_inventory_snapshot(con) -> dict:
    """Daily snapshot extraction, one SnapshotDate-month partition at a time (date order -> zone maps)."""
    months = [r[0] for r in con.execute(
        "SELECT DISTINCT date_trunc('month', snapshotdate)::DATE FROM inc_warehouse ORDER BY 1").fetchall()]
    total = 0
    for mo in months:
        t0 = time.perf_counter()
        n = con.execute(f"""
            INSERT INTO inv.fact_inventory_snapshot
            SELECT x.inventorysnapshotid, {dk('x.snapshotdate')}, {dk('x.batchexpirydate')},
                   coalesce(m.medicine_sk, -1), coalesce(w.warehouse_sk, -1), coalesce(z.zone_sk, -1),
                   coalesce(b.batch_sk, -1), coalesce(pr.profile_sk, -1), coalesce(bd.band_sk, -1),
                   x.warehouselotid, x.inboundshipmentid,
                   x.openingquantitypacks, x.receivedquantitypacks, x.putawayquantitypacks, x.quarantinequantitypacks,
                   x.availablequantitypacks, x.reservedquantitypacks, x.pickedquantitypacks, x.shippedquantitypacks,
                   x.transferinquantitypacks, x.transferoutquantitypacks, x.damagedquantitypacks, x.expiredquantitypacks,
                   x.adjustmentquantitypacks, x.closingquantitypacks, x.cyclecountvariancepacks, x.allocatedbincapacitypacks,
                   x.dtx, round(100.0 * x.dtx / nullif(m.shelf_life_months * 30.4375, 0), 1),
                   x.docktostockhours, x.orderpickingaccuracypct,
                   m.unit_mfg_cost_usd, m.wholesale_price_usd, x.closingquantitypacks * m.wholesale_price_usd,
                   date_trunc('month', x.snapshotdate)::DATE, x._batch_label, current_timestamp
            FROM (SELECT *, greatest(datediff('day', snapshotdate, batchexpirydate), 0) AS dtx FROM inc_warehouse
                  WHERE date_trunc('month', snapshotdate) = ?) x
            LEFT JOIN inv.dim_warehouse w ON w.warehouse_id = x.warehouseid
            LEFT JOIN inv.dim_storage_zone z ON z.storage_zone_id = x.storagezoneid
            LEFT JOIN inv.dim_batch b ON b.production_batch_id = x.productionbatchid
            LEFT JOIN inv.dim_inventory_profile pr ON pr.profile_hash = md5(concat_ws('|', x.inventorystatus,
                 x.warehouseactivitystatus, x.stockoutflag, x.nearexpiryflag, x.fefocomplianceflag, x.cyclecountperformedflag))
            LEFT JOIN inv.dim_shelf_life_band bd ON x.dtx BETWEEN bd.min_days AND bd.max_days
            {_med_join('x', 'x.snapshotdate')}
            ORDER BY x.snapshotdate, x.warehouselotid""", [mo]).fetchone()[0]
        labels = ",".join(r[0] for r in con.execute(
            "SELECT DISTINCT _batch_label FROM inc_warehouse WHERE date_trunc('month', snapshotdate) = ? ORDER BY 1",
            [mo]).fetchall())
        con.execute("INSERT INTO inv.etl_partition_log VALUES (current_timestamp, ?, ?, ?, ?)",
                    [mo, labels, n, time.perf_counter() - t0])
        total += n
    return {"fact_snapshot_rows": total, "partitions": len(months)}


# --------------------------------------------------------------------------- aggregates
def refresh_aggregates(con) -> dict:
    """Rebuilt from the facts on every load (seconds): the trailing-28-day demand of a day depends on the
    previous 27 days, and a new quarter changes the 'as of' date of every expiry bucket."""
    con.execute("""
        CREATE OR REPLACE TEMP TABLE lot_day AS
        SELECT d.full_date AS snapshot_date, w.warehouse_id, m.medicine_id, f.warehouse_lot_id,
               f.available_packs, f.picked_packs, f.closing_packs, f.days_to_expiry, f.expiry_date_key,
               p.fefo_compliance_flag
        FROM inv.fact_inventory_snapshot f
        JOIN mart.dim_date d ON d.date_key = f.snapshot_date_key
        JOIN inv.dim_warehouse w USING (warehouse_sk)
        JOIN mart.dim_medicine m USING (medicine_sk)
        JOIN inv.dim_inventory_profile p USING (profile_sk)""")
    # strict FEFO: lot picked while an earlier-expiring lot of the same SKU in the same warehouse still had available stock
    con.execute("""
        CREATE OR REPLACE TEMP TABLE fefo_viol AS
        SELECT a.snapshot_date, a.warehouse_id, a.medicine_id, a.warehouse_lot_id
        FROM lot_day a WHERE a.picked_packs > 0 AND EXISTS (
            SELECT 1 FROM lot_day b WHERE b.snapshot_date = a.snapshot_date AND b.warehouse_id = a.warehouse_id
              AND b.medicine_id = a.medicine_id AND b.expiry_date_key < a.expiry_date_key
              AND b.available_packs > 0)""")
    con.execute("""
        CREATE OR REPLACE TEMP TABLE day_wm AS
        SELECT d.full_date AS snapshot_date, w.warehouse_id, m.medicine_id,
               count(*) lots, sum(f.closing_packs) closing_packs, sum(f.available_packs) available_packs,
               sum(f.quarantine_packs) quarantine_packs, sum(f.reserved_packs) reserved_packs,
               sum(f.received_packs) received_packs, sum(f.shipped_packs) shipped_packs, sum(f.picked_packs) picked_packs,
               sum(f.damaged_packs) damaged_packs, sum(f.expired_packs) expired_packs,
               sum(f.closing_packs) FILTER (WHERE f.days_to_expiry <= 30) exp_30_packs,
               sum(f.closing_packs) FILTER (WHERE f.days_to_expiry BETWEEN 31 AND 60) exp_60_packs,
               sum(f.closing_packs) FILTER (WHERE f.days_to_expiry BETWEEN 61 AND 90) exp_90_packs,
               sum(f.stock_value_usd) stock_value_usd,
               sum(f.stock_value_usd) FILTER (WHERE f.days_to_expiry <= 30) exp_30_value_usd,
               sum(f.stock_value_usd) FILTER (WHERE f.days_to_expiry BETWEEN 31 AND 60) exp_60_value_usd,
               sum(f.stock_value_usd) FILTER (WHERE f.days_to_expiry BETWEEN 61 AND 90) exp_90_value_usd,
               count(*) FILTER (WHERE f.picked_packs > 0) pick_lots,
               count(*) FILTER (WHERE f.picked_packs > 0 AND p.fefo_compliance_flag = 'N') fefo_flag_violations
        FROM inv.fact_inventory_snapshot f
        JOIN mart.dim_date d ON d.date_key = f.snapshot_date_key
        JOIN inv.dim_warehouse w USING (warehouse_sk)
        JOIN mart.dim_medicine m USING (medicine_sk)
        JOIN inv.dim_inventory_profile p USING (profile_sk)
        GROUP BY ALL""")
    con.execute("DELETE FROM inv.agg_stock_daily")
    n = con.execute("""
        INSERT INTO inv.agg_stock_daily
        WITH last_day AS (SELECT max(snapshot_date) d FROM day_wm),
        pairs AS (SELECT warehouse_id, medicine_id, min(snapshot_date) first_day FROM day_wm GROUP BY ALL),
        grid AS (SELECT p.warehouse_id, p.medicine_id, t.d::DATE AS snapshot_date
                 FROM pairs p, last_day l, range(p.first_day, l.d + INTERVAL 1 DAY, INTERVAL 1 DAY) t(d)),
        params AS (SELECT medicine_id, any_value(safety_stock_days) ss, any_value(mfg_lead_time_days) lt,
                          any_value(reorder_review_cycle_days) rc FROM mart.dim_medicine WHERE is_current GROUP BY 1),
        filled AS (
            SELECT g.snapshot_date, g.warehouse_id, g.medicine_id, coalesce(x.lots, 0) lots,
                   coalesce(x.closing_packs, 0) closing_packs, coalesce(x.available_packs, 0) available_packs,
                   coalesce(x.quarantine_packs, 0) quarantine_packs, coalesce(x.reserved_packs, 0) reserved_packs,
                   coalesce(x.received_packs, 0) received_packs, coalesce(x.shipped_packs, 0) shipped_packs,
                   coalesce(x.picked_packs, 0) picked_packs, coalesce(x.damaged_packs, 0) damaged_packs,
                   coalesce(x.expired_packs, 0) expired_packs, coalesce(x.exp_30_packs, 0) exp_30_packs,
                   coalesce(x.exp_60_packs, 0) exp_60_packs, coalesce(x.exp_90_packs, 0) exp_90_packs,
                   coalesce(x.stock_value_usd, 0) stock_value_usd, coalesce(x.exp_30_value_usd, 0) exp_30_value_usd,
                   coalesce(x.exp_60_value_usd, 0) exp_60_value_usd, coalesce(x.exp_90_value_usd, 0) exp_90_value_usd,
                   avg(coalesce(x.shipped_packs, 0)) OVER (PARTITION BY g.warehouse_id, g.medicine_id ORDER BY g.snapshot_date
                                                           ROWS BETWEEN 27 PRECEDING AND CURRENT ROW) AS dmd,
                   coalesce(x.pick_lots, 0) pick_lots, coalesce(x.fefo_flag_violations, 0) fefo_flag_violations,
                   coalesce(p.ss, 30) ss, coalesce(p.lt, 21) lt, coalesce(p.rc, 7) rc
            FROM grid g
            LEFT JOIN day_wm x USING (snapshot_date, warehouse_id, medicine_id)
            LEFT JOIN params p USING (medicine_id))
        SELECT f.snapshot_date, f.warehouse_id, f.medicine_id, f.lots, f.closing_packs, f.available_packs,
               f.quarantine_packs, f.reserved_packs, f.received_packs, f.shipped_packs, f.picked_packs, f.damaged_packs,
               f.expired_packs, f.exp_30_packs, f.exp_60_packs, f.exp_90_packs, f.stock_value_usd, f.exp_30_value_usd,
               f.exp_60_value_usd, f.exp_90_value_usd,
               round(f.dmd, 2), round(f.available_packs / nullif(f.dmd, 0), 1),
               round(f.dmd * f.ss, 0), round(f.dmd * (f.ss + f.lt), 0), round(f.dmd * (f.ss + f.lt + f.rc), 0),
               CASE WHEN f.closing_packs = 0 AND f.dmd = 0 THEN 'Inactive'
                    WHEN f.available_packs = 0 AND f.dmd = 0 THEN 'On hold'
                    WHEN f.available_packs = 0 THEN 'Stockout'
                    WHEN f.dmd = 0 THEN 'Overstock'
                    WHEN f.available_packs < f.dmd * f.ss THEN 'Below safety'
                    WHEN f.available_packs < f.dmd * (f.ss + f.lt) THEN 'Reorder'
                    WHEN f.available_packs > 2 * f.dmd * (f.ss + f.lt + f.rc) THEN 'Overstock'
                    ELSE 'Healthy' END,
               f.pick_lots, f.fefo_flag_violations, coalesce(v.n, 0)
        FROM filled f
        LEFT JOIN (SELECT snapshot_date, warehouse_id, medicine_id, count(*) n FROM fefo_viol GROUP BY ALL) v
               USING (snapshot_date, warehouse_id, medicine_id)
        ORDER BY f.snapshot_date, f.warehouse_id, f.medicine_id""").fetchone()[0]
    con.execute("DELETE FROM inv.agg_fefo_monthly")
    fm = con.execute("""
        INSERT INTO inv.agg_fefo_monthly
        SELECT date_trunc('month', l.snapshot_date)::DATE, l.warehouse_id, count(*), sum(l.picked_packs),
               count(*) FILTER (WHERE l.fefo_compliance_flag = 'Y'),
               sum(l.picked_packs) FILTER (WHERE l.fefo_compliance_flag = 'Y'),
               count(v.warehouse_lot_id),
               round(100.0 * count(*) FILTER (WHERE l.fefo_compliance_flag = 'Y') / count(*), 2),
               round(100.0 - 100.0 * count(v.warehouse_lot_id) / count(*), 2)
        FROM lot_day l LEFT JOIN fefo_viol v USING (snapshot_date, warehouse_id, medicine_id, warehouse_lot_id)
        WHERE l.picked_packs > 0 GROUP BY 1, 2 ORDER BY 1, 2""").fetchone()[0]
    return {"agg_stock_daily_rows": n, "agg_fefo_monthly_rows": fm}


def export_gold_parquet(con) -> None:
    gold = config.WAREHOUSE_DIR / "gold" / "inv"
    gold.mkdir(parents=True, exist_ok=True)
    con.execute(f"""COPY (SELECT f.*, year(snapshot_month) AS year, month(snapshot_month) AS month
                          FROM inv.fact_inventory_snapshot f)
                    TO '{(gold / 'fact_inventory_snapshot').as_posix()}'
                    (FORMAT parquet, PARTITION_BY (year, month), OVERWRITE_OR_IGNORE)""")
    con.execute(f"COPY inv.agg_stock_daily TO '{(gold / 'agg_stock_daily.parquet').as_posix()}' (FORMAT parquet)")


# --------------------------------------------------------------------------- entry point
def load_inventory_mart(export_parquet: bool = True) -> dict:
    t0 = time.perf_counter()
    out: dict = {}
    with duck() as con, tempfile.TemporaryDirectory() as tmp:
        init_inv(con)
        marks = {}
        for key in SOURCES:
            n, mx = _pull(con, key, tmp)
            out[f"in_{key}"], marks[key] = n, mx
        labels = ",".join(sorted({r[0] for k in SOURCES for r in con.execute(
            f"SELECT DISTINCT _batch_label FROM inc_{k}").fetchall() if r[0]}))
        con.execute("BEGIN TRANSACTION")
        try:
            out["dim_medicine_enriched"] = enrich_dim_medicine(con, tmp)
            load_small_dims(con)
            out.update(load_dim_batch(con))
            out["fact_production_rows"] = load_fact_production_batch(con)
            out["fact_shipment_rows"] = load_fact_inbound_shipment(con)
            out.update(load_fact_inventory_snapshot(con))
            out.update(refresh_aggregates(con))
            for k, mx in marks.items():
                con.execute("INSERT OR REPLACE INTO inv.etl_watermark VALUES (?, ?, current_timestamp)", [k, mx])
            con.execute("INSERT INTO inv.etl_load_log VALUES (current_timestamp, 'load_inventory_mart', ?, ?, ?, ?)",
                        [labels, sum(out[f"in_{k}"] for k in SOURCES),
                         out["fact_snapshot_rows"] + out["fact_shipment_rows"] + out["fact_production_rows"],
                         time.perf_counter() - t0])
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        if export_parquet and out["fact_snapshot_rows"]:
            export_gold_parquet(con)
        con.execute("CHECKPOINT")
    out["duration_s"] = round(time.perf_counter() - t0, 2)
    out["batch_labels"] = labels
    log.info("inventory mart load: %s", out)
    return out


def reconcile() -> dict:
    """Every validated staging row of the 3 sources must be in the mart exactly once (manufacturing: one row per
    order), and no fact row may point at an unknown warehouse / medicine."""
    from pipeline.db import pg_fetch
    stg = dict(pg_fetch("""SELECT 'warehouse', count(*) FROM staging.stg_warehouse
                           UNION ALL SELECT 'delivery', count(*) FROM staging.stg_delivery
                           UNION ALL SELECT 'manufacturing', count(DISTINCT manufacturingorderid) FROM staging.stg_manufacturing"""))
    with duck(read_only=True) as con:
        mart = {"warehouse": con.execute("SELECT count(*) FROM inv.fact_inventory_snapshot").fetchone()[0],
                "delivery": con.execute("SELECT count(*) FROM inv.fact_inbound_shipment").fetchone()[0],
                "manufacturing": con.execute("SELECT count(*) FROM inv.fact_production_batch").fetchone()[0]}
        orphans = con.execute("""SELECT count(*) FROM inv.fact_inventory_snapshot
                                 WHERE medicine_sk = -1 OR warehouse_sk = -1 OR batch_sk = -1 OR band_sk = -1""").fetchone()[0]
        inferred = con.execute("SELECT count(*) FROM inv.dim_batch WHERE is_inferred AND batch_sk > 0").fetchone()[0]
    res = {**{f"staging_{k}": v for k, v in stg.items()}, **{f"mart_{k}": v for k, v in mart.items()},
           "orphan_snapshot_rows": orphans, "inferred_batches": inferred}
    if any(stg[k] != mart[k] for k in stg) or orphans:
        raise ValueError(f"inventory reconciliation failed: {res}")
    return res


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(load_inventory_mart())
    print(reconcile())
