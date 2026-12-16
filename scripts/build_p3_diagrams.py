"""Draws the Phase-3 diagrams:  docs/diagrams/p3_star_schema.png   (traceability mart: 4 facts + conformed dims)
                              docs/diagrams/p3_refresh_flow.png   (speed layer + batch layer, the 3 new DAGs, assets)"""
from __future__ import annotations

import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_p2_diagrams import ASSET, CONF, DIM, FACT, MUTED, NAVY, NEW, OLD, arrow, box, link  # noqa: E402

OUT = Path(__file__).resolve().parents[1] / "docs" / "diagrams"
SPEED = "#fdf0f0"


def star() -> None:
    fig, ax = plt.subplots(figsize=(17, 11.2), dpi=150)
    ax.set_xlim(0, 17); ax.set_ylim(0, 11.2); ax.axis("off")
    ax.text(0.2, 11.1, "Phase 3 - Traceability & Cold-Chain mart (DuckDB schema trc): four facts on conformed Phase-1/2 dimensions",
            fontsize=13, weight="bold", color=NAVY, va="top")
    rd = box(ax, 5.6, 5.55, 5.8, 3.1, "fact_sensor_reading", [
        "TRANSACTION  -  grain: one validated reading", "date_key, hour_key, device, vehicle, warehouse,",
        "zone, binding medicine (SCD-2), reading profile", "temperature, humidity, shock, battery,",
        "limit min/max applied, deviation, interval min,", "DWH breach flags; partition: event_month"], fc=FACT, fs=8.6)
    hr = box(ax, 5.6, 2.55, 5.8, 2.7, "fact_thermal_exposure_hourly", [
        "PERIODIC SNAPSHOT  -  logger x clock hour", "readings, min / avg / max temp & humidity,",
        "breach readings, excursion minutes,", "degree-minutes, MKT accumulator (additive)",
        "status: In range | Near limit | Excursion"], fc=FACT, fs=8.6)
    ex = box(ax, 11.7, 2.55, 5.1, 2.7, "fact_excursion_event", [
        "ACCUMULATING SNAPSHOT  -  1 row / episode", "start / end date keys (role-playing)",
        "open -> closed: duration, peak deviation,", "severity, alert latency,",
        "packs + goods value exposed"], fc=FACT, fs=8.6)
    sh = box(ax, 0.2, 0.2, 5.2, 2.75, "fact_shipment_traceability", [
        "TRANSACTION  -  1 row / shipment line (03)", "batch -> plant -> carrier/vehicle -> DC",
        "packs shipped / received / damaged / short,", "OTIF flags, freight USD (/pack, /mile)",
        "telemetry verdict, max temp, MKT"], fc=FACT, fs=8.4)
    med = box(ax, 0.2, 7.4, 4.8, 2.6, "mart.dim_medicine  (conformed)", [
        "SCD-2, point-in-time join", "StorageMin/MaxTempC, MaxHumidityPct", "= the dynamic validation range",
        "(strictest SKU per zone / shipment)"], fc=CONF, fs=8.4)
    dat = box(ax, 12.0, 8.1, 4.8, 1.9, "mart.dim_date  (conformed)", [
        "role-playing: reading, excursion start/end,", "dispatch, promised, delivery date"], fc=CONF, fs=8.4)
    inv = box(ax, 0.2, 3.3, 4.8, 3.7, "inv.* (conformed, Phase 2)", [
        "dim_warehouse, dim_storage_zone", "  (+ zones only the IoT knows)", "dim_carrier, dim_plant,",
        "dim_batch (lot genealogy root)", "fact_inventory_snapshot", "  -> stock exposed in a zone"], fc=CONF, fs=8.4)
    dev = box(ax, 5.6, 8.95, 3.0, 1.35, "dim_device  (SCD-1)", ["891+ loggers, limits applied"], fs=8.2)
    veh = box(ax, 8.85, 8.95, 2.9, 1.35, "dim_vehicle  (derived)", ["1 per transport logger"], fs=8.2)
    rp = box(ax, 12.0, 6.75, 4.8, 1.1, "dim_reading_profile  (junk)", ["quality x door x late x validation"], fs=8.2)
    hrd = box(ax, 12.0, 5.5, 4.8, 1.0, "dim_hour", ["0-23, day part"], fs=8.2)
    ep = box(ax, 12.0, 0.9, 4.8, 1.3, "dim_excursion_profile  (junk)", ["type x severity x status x asset"], fs=8.2)
    agg = box(ax, 6.0, 0.2, 5.4, 2.0, "aggregates", ["agg_zone_daily", "agg_carrier_monthly", "(rebuilt every load)"], fc="#f3eefc", fs=8.4)
    for a, b in [((5.0, 8.6), (5.6, 7.6)), ((5.0, 5.2), (5.6, 6.5)), ((5.0, 4.5), (5.6, 3.9)), ((7.1, 8.95), (7.4, 8.65)),
                 ((10.3, 8.95), (9.8, 8.65)), ((12.0, 9.0), (11.4, 8.4)), ((11.4, 7.3), (12.0, 7.3)), ((11.4, 6.0), (12.0, 6.0)),
                 ((14.25, 2.2), (14.25, 2.55)), ((2.6, 3.3), (2.6, 2.95)), ((2.6, 7.4), (2.6, 7.0)), ((8.5, 5.55), (8.5, 5.25)),
                 ((11.4, 4.0), (11.7, 4.0))]:
        link(ax, a, b)
    fig.savefig(OUT / "p3_star_schema.png", bbox_inches="tight", facecolor="white")
    print("wrote p3_star_schema.png")


def flow() -> None:
    fig, ax = plt.subplots(figsize=(17, 8.2), dpi=150)
    ax.set_xlim(0, 17); ax.set_ylim(0, 8.2); ax.axis("off")
    ax.text(0.2, 8.15, "Phase 3 refresh chain - speed layer every 2 min (Postgres trc_live) + batch layer per refresh (DuckDB trc)",
            fontsize=13, weight="bold", color=NAVY, va="top")
    box(ax, 0.2, 4.4, 2.6, 2.7, "sdi_oversampling", ["refresh_id 5 = 2027Q1", "refresh_id 6 = 2027Q2", "IoT v2: trajectories",
                                                     "+ cold-chain scenarios"], fc=OLD, tfs=10.5, fs=8.8)
    box(ax, 3.4, 5.2, 3.0, 2.2, "sdi_batch_pipeline", ["ingest 01-06 -> staging", "SDI mart"], fc=OLD, tfs=10.5, fs=8.8)
    box(ax, 3.4, 2.3, 3.0, 2.2, "sdi_stream_ingest", ["IoT -> FastAPI micro-", "batches -> staging.stg_iot"], fc=OLD, tfs=10.5, fs=8.8)
    box(ax, 7.1, 5.2, 3.1, 2.2, "ier_inventory_pipeline", ["inventory mart: batch,", "carrier, zone dims"], fc=OLD, tfs=10.5, fs=8.8)
    box(ax, 7.1, 0.25, 3.6, 3.6, "trc_telemetry_microbatch (NEW)", ["every 2 min, short-circuit", "dynamic limits (strictest SKU)",
                                                                     "<= 5 x 20k readings, 1 txn each:", "  range validation",
                                                                     "  device state, episodes", "  hourly exposure upsert",
                                                                     "alerts; caught up? -> asset"], fc=SPEED, tfs=10.2, fs=8.6)
    box(ax, 11.2, 3.9, 3.0, 3.5, "trc_traceability_pipeline (NEW)", ["wait_for_speed_layer", "check_new_trace_data",
                                                                     "build mart (4 facts)", "reconcile speed = batch",
                                                                     "query layer, storage"], fc=NEW, tfs=9.6, fs=8.6)
    box(ax, 11.2, 0.75, 3.0, 2.25, "trc_bi_refresh (NEW)", ["publish bi_trc (1 txn)", "reconcile", "bi query stats"], fc=NEW,
        tfs=10, fs=8.6)
    box(ax, 14.8, 0.25, 2.0, 6.55, "Grafana TRC", ["0 Overview", "A Live heatmaps", "   (reads trc_live", "   every minute)",
                                                 "B Carrier OTIF", "   & freight", "C Traceability"], fc=NEW, tfs=10.2, fs=8.6)
    arrow(ax, (2.8, 6.3), (3.4, 6.3), "LANDING")
    arrow(ax, (2.0, 4.4), (3.4, 3.4), "STREAM", dy=0.05)
    arrow(ax, (6.4, 6.3), (7.1, 6.3), "MART")
    arrow(ax, (6.4, 3.0), (7.1, 2.6), "stg_iot", dy=0.0)
    arrow(ax, (10.2, 6.3), (11.2, 6.3), "INV_MART")
    arrow(ax, (10.7, 3.0), (11.2, 4.4), "TRC_LIVE", dy=-0.55)
    arrow(ax, (12.7, 3.9), (12.7, 3.0), "TRC_MART", dy=-0.1)
    arrow(ax, (14.2, 1.9), (14.8, 1.9))
    arrow(ax, (10.7, 0.5), (14.8, 0.5), dashed=True, color="#d03b3b")
    ax.text(11.25, 7.6, "runs when INV_MART AND TRC_LIVE are new (+ daily 03:00 UTC)", fontsize=8.6, color=MUTED, style="italic")
    ax.text(7.15, 4.05, "speed layer: Postgres trc_live (live heatmaps)", fontsize=8.6, color="#a33", style="italic")
    fig.savefig(OUT / "p3_refresh_flow.png", bbox_inches="tight", facecolor="white")
    print("wrote p3_refresh_flow.png")


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    star()
    flow()
