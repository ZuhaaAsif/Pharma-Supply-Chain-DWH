"""Draws the Phase-2 diagrams:  docs/diagrams/p2_star_schema.png  (inventory mart, 3 fact types + conformed dims)
                              docs/diagrams/p2_refresh_flow.png  (automated refresh chain incl. the 2 new DAGs)"""
from __future__ import annotations

from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

OUT = Path(__file__).resolve().parents[1] / "docs" / "diagrams"
NAVY, INK, MUTED = "#1F3A5F", "#1b1b1b", "#5f5e5a"
FACT, DIM, CONF, AGG, NEW, OLD, ASSET = "#fde7d9", "#eef2f7", "#e7f3ec", "#f3eefc", "#e7f3ec", "#eef2f7", "#fff4d6"


def box(ax, x, y, w, h, title, lines=(), fc=DIM, ec=NAVY, fs=9.0, tfs=10.5):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.10", fc=fc, ec=ec, lw=1.3))
    ax.text(x + w / 2, y + h - 0.18, title, ha="center", va="top", fontsize=tfs, weight="bold", color=NAVY)
    for i, ln in enumerate(lines):
        ax.text(x + 0.14, y + h - 0.62 - i * 0.31, ln, ha="left", va="top", fontsize=fs, color=INK)
    return (x, y, w, h)


def link(ax, a, b, color=MUTED, label="", dy=0.12, style="-", lw=1.1):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-", lw=lw, color=color, linestyle=style, shrinkA=1, shrinkB=1))
    if label:
        ax.text((a[0] + b[0]) / 2, (a[1] + b[1]) / 2 + dy, label, ha="center", fontsize=7.6, color=MUTED, style="italic")


def arrow(ax, a, b, label="", dashed=False, color=NAVY, dy=0.16):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=16, lw=1.6, color=color,
                                 linestyle="--" if dashed else "-", shrinkA=2, shrinkB=2))
    if label:
        ax.text((a[0] + b[0]) / 2, (a[1] + b[1]) / 2 + dy, label, ha="center", va="bottom", fontsize=8.6, color=MUTED,
                style="italic", bbox=dict(fc=ASSET, ec="#d9b44a", boxstyle="round,pad=0.25", lw=0.8))


def star() -> None:
    fig, ax = plt.subplots(figsize=(17, 10.4), dpi=150)
    ax.set_xlim(0, 17); ax.set_ylim(0, 10.4); ax.axis("off")
    ax.text(0.2, 10.3, "Phase 2 - Inventory, Expiry & Replenishment mart (DuckDB schema inv): three fact types sharing conformed dimensions",
            fontsize=13, weight="bold", color=NAVY, va="top")
    # facts
    snap = box(ax, 5.7, 4.0, 5.6, 4.1, "fact_inventory_snapshot", [
        "PERIODIC SNAPSHOT  -  grain: lot x day", "snapshot_date_key, expiry_date_key (role-playing)",
        "medicine_sk, warehouse_sk, zone_sk, batch_sk,", "profile_sk (junk), band_sk (band dim)",
        "deg: inventory_snapshot_id, warehouse_lot_id,", "        inbound_shipment_id",
        "opening / received / available / quarantine /", "picked / shipped / expired / closing packs (semi-add.)",
        "days_to_expiry, shelf-life %, value (point-in-time)", "partition key: snapshot_month (date-ordered)"], fc=FACT, fs=8.6)
    prod = box(ax, 0.2, 0.25, 5.2, 3.0, "fact_production_batch", [
        "ACCUMULATING SNAPSHOT  -  1 row / order", "order, planned/actual start, planned/actual",
        "completion, release, expiry date keys", "planned / actual / rejected / released packs",
        "yield %, delay days, order->release days,", "cost per released pack"], fc=FACT, fs=8.6)
    ax.text(2.8, 0.45, "keys: batch, medicine (SCD-2), plant, 7 dates", ha="center", fontsize=7.8, color=MUTED, style="italic")
    ship = box(ax, 11.6, 0.25, 5.2, 3.0, "fact_inbound_shipment", [
        "TRANSACTION  -  1 row / shipment line", "dispatch, promised, delivery date keys",
        "batch, medicine, plant, warehouse, carrier", "shipped / received / damaged / short packs",
        "lead time days, delay days, freight USD", "OTIF, temperature-excursion flags"], fc=FACT, fs=8.6)
    ax.text(14.2, 0.45, "keys: batch, medicine, plant, warehouse, carrier, 3 dates", ha="center", fontsize=7.8, color=MUTED, style="italic")
    # conformed (shared with SDI)
    med = box(ax, 0.2, 7.0, 4.6, 2.9, "mart.dim_medicine  (conformed)", [
        "SCD-2 on price / cost / status", "point-in-time join on the fact's own date",
        "+ Type-1 replenishment columns (Phase 2):", "  safety_stock_days, mfg_lead_time_days,",
        "  reorder_review_cycle_days,", "  min_remaining_shelf_life_days"], fc=CONF, fs=8.4)
    dat = box(ax, 12.2, 7.6, 4.6, 2.3, "mart.dim_date  (conformed)", [
        "role-playing: snapshot, expiry, order,", "start, completion, release, dispatch,",
        "promised, delivery date", "extended to 2032 for expiry dates"], fc=CONF, fs=8.4)
    # inv dims
    wh = box(ax, 0.2, 4.35, 4.6, 2.3, "dim_warehouse  (SCD-1)", ["6 regional DCs: city, state, region,",
                                                               "capacity, cold / ambient zones",
                                                               "outrigger: dim_storage_zone (84)"], fs=8.4)
    bat = box(ax, 5.9, 8.45, 5.2, 1.6, "dim_batch  (SCD-1 + inferred members)", [
        "production batch: plant, QA status, release, expiry", "late-arriving batch -> inferred row, completed later"], fs=8.4)
    prof = box(ax, 12.2, 5.25, 4.6, 1.9, "dim_inventory_profile  (junk)", [
        "inventory status x activity status x", "stockout / near-expiry / FEFO / cycle-count flags"], fs=8.4)
    band = box(ax, 12.2, 3.45, 4.6, 1.45, "dim_shelf_life_band  (static)", [
        "Expired, 1-30, 31-60, 61-90, 91-180, ..."], fs=8.4)
    pl = box(ax, 5.7, 1.0, 2.6, 1.6, "dim_plant", ["4 plants (SCD-1)"], fs=8.4)
    car = box(ax, 8.7, 1.0, 2.6, 1.6, "dim_carrier", ["5 carriers, mode,", "cold-chain capable"], fs=8.4)
    agg = box(ax, 5.7, 2.75, 5.6, 1.05, "Aggregates (rebuilt each load)",
              ["agg_stock_daily: warehouse x SKU x day - cover, ROP, status, FEFO", "agg_fefo_monthly: warehouse x month FEFO score"],
              fc=AGG, tfs=9, fs=8.2)
    c = lambda b, side: {"l": (b[0], b[1] + b[3] / 2), "r": (b[0] + b[2], b[1] + b[3] / 2),
                         "t": (b[0] + b[2] / 2, b[1] + b[3]), "b": (b[0] + b[2] / 2, b[1])}[side]
    for d, s1, s2 in ((med, "r", "l"), (wh, "r", "l"), (dat, "l", "r"), (prof, "l", "r"), (band, "l", "r")):
        link(ax, c(d, s1), c(snap, s2) if s2 in "lr" else c(snap, s2))
    link(ax, c(bat, "b"), c(snap, "t"))
    link(ax, c(pl, "l"), c(prod, "r")); link(ax, c(car, "r"), c(ship, "l"))
    ax.text(0.2, 0.02, "Lines = keys of the snapshot fact. The production and shipment facts use the same dimensions "
            "(medicine, date, batch, warehouse) plus plant / carrier. Green = conformed, shared with the Phase-1 SDI mart.",
            fontsize=8.4, color=MUTED)
    fig.savefig(OUT / "p2_star_schema.png", bbox_inches="tight", facecolor="white")
    print("wrote p2_star_schema.png")


def flow() -> None:
    fig, ax = plt.subplots(figsize=(17, 7.2), dpi=150)
    ax.set_xlim(0, 17); ax.set_ylim(0, 7.2); ax.axis("off")
    box(ax, 0.2, 3.7, 2.7, 2.6, "sdi_oversampling", ["refresh_id 3 = 2026Q3", "refresh_id 4 = 2026Q4", "7 files, 1 quarter",
                                                     "quality_check, publish"], fc=OLD, tfs=11, fs=9)
    box(ax, 3.6, 3.4, 3.2, 3.2, "sdi_batch_pipeline", ["file watcher -> FastAPI -> ODS", "validate_to_staging (R1-R8)",
                                                       "  incl. 02 / 03 / 04", "SDI star schema + query layer",
                                                       "storage metrics"], fc=OLD, tfs=11, fs=9)
    box(ax, 3.6, 0.35, 3.2, 1.9, "sdi_stream_ingest", ["IoT micro-batches", "(Phase 3 input)"], fc=OLD, tfs=11, fs=9)
    box(ax, 7.7, 3.2, 3.6, 3.6, "ier_inventory_pipeline (NEW)", ["check_new_snapshots (short-circuit)",
                                                                  "build_inventory_mart", "  month partitions, SCD1,",
                                                                  "  inferred batches, 3 facts", "reconcile_inventory",
                                                                  "run_inventory_query_layer", "capture_storage_metrics"],
        fc=NEW, tfs=11, fs=9)
    box(ax, 7.7, 0.35, 3.6, 2.2, "sdi_bi_refresh", ["Phase-1 SDI dashboards", "(also refreshed)"], fc=OLD, tfs=11, fs=9)
    box(ax, 12.1, 3.7, 2.4, 2.6, "ier_bi_refresh (NEW)", ["publish_bi_inv", "  (1 transaction)", "reconcile_bi_inv",
                                                          "bi_summary"], fc=NEW, tfs=10.5, fs=9)
    box(ax, 14.9, 3.7, 2.0, 2.6, "Grafana", ["IER 0 Overview", "IER A Stock", "IER B Expiry", "IER C FEFO"], fc=NEW, tfs=11, fs=9)
    arrow(ax, (2.9, 5.0), (3.6, 5.0), "LANDING")
    arrow(ax, (2.2, 3.7), (3.6, 1.3), "STREAM", dy=0.05)
    arrow(ax, (6.8, 5.0), (7.7, 5.0), "MART_ASSET")
    arrow(ax, (6.8, 4.0), (7.7, 1.5), "MART_ASSET", dy=-0.35)
    arrow(ax, (11.3, 5.0), (12.1, 5.0), "INV_MART")
    arrow(ax, (14.5, 5.0), (14.9, 5.0))
    ax.text(14.9, 3.45, "Postgres bi_inv.*\nauto-refresh 30 s", fontsize=8.6, color=MUTED, va="top")
    ax.text(7.7, 3.0, "+ daily 02:00 UTC schedule (skips itself if nothing new)", fontsize=8.6, color=MUTED, style="italic")
    ax.text(0.2, 7.15, "Phase 2 refresh chain - one manual trigger (sdi_oversampling); Airflow Assets start every DAG after it",
            fontsize=13, weight="bold", color=NAVY, va="top")
    fig.savefig(OUT / "p2_refresh_flow.png", bbox_inches="tight", facecolor="white")
    print("wrote p2_refresh_flow.png")


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    star()
    flow()
