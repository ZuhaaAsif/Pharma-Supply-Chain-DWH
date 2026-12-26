"""Draws the Phase-4 diagrams (Living Coral + Aqua Splash palette, white background for print):
    docs/diagrams/p4_constellation.png     enterprise fact constellation: facts of 3 marts + con.* on conformed dims
    docs/diagrams/p4_master_workflow.png   master_constellation: branch, phase DAGs, cross-mart sensors, con build, SLA

    python scripts/reports/build_p4_diagrams.py
"""
from __future__ import annotations

from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

OUT = Path(__file__).resolve().parents[2] / "docs" / "diagrams"
INK, MUTED = "#0B1F26", "#2F6E75"
CORAL, CORAL_T, CORAL_L = "#C2493F", "#FFB3AA", "#FFE3DF"
AQUA, AQUA_T, AQUA_L = "#2F6E75", "#C4E8E9", "#E7F4F5"
CON_FILL = "#FF6F61"


def box(ax, x, y, w, h, title, lines=(), fc=AQUA_L, ec=AQUA, fs=8.6, tfs=10.2, tc=INK):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="square,pad=0.02", fc=fc, ec=ec, lw=1.8))
    ax.text(x + w / 2, y + h - 0.16, title, ha="center", va="top", fontsize=tfs, weight="bold", color=tc, family="monospace")
    off = 0.27 * title.count(chr(10))
    for i, ln in enumerate(lines):
        ax.text(x + 0.14, y + h - 0.58 - off - i * 0.29, ln, ha="left", va="top", fontsize=fs, color=INK)
    return x, y, w, h


def line(ax, a, b, color=MUTED, lw=1.2, style="-", head=False, label="", dy=0.1):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>" if head else "-", mutation_scale=15, lw=lw, color=color,
                                 linestyle=style, shrinkA=2, shrinkB=2))
    if label:
        ax.text((a[0] + b[0]) / 2, (a[1] + b[1]) / 2 + dy, label, ha="center", va="bottom", fontsize=8, color=CORAL,
                style="italic", bbox=dict(fc="white", ec=CORAL_T, boxstyle="square,pad=0.2", lw=0.8))


def constellation() -> None:
    fig, ax = plt.subplots(figsize=(17, 11), dpi=150)
    ax.set_xlim(0, 17); ax.set_ylim(0, 11); ax.axis("off")
    ax.text(0.2, 10.9, "Phase 4 - Enterprise Fact Constellation: the facts of three marts share conformed dimensions; "
                       "con.* integrates them at a common grain", fontsize=12.5, weight="bold", color=CORAL, va="top")
    # conformed dimensions (centre column)
    dd = box(ax, 6.6, 8.2, 3.8, 1.5, "mart.dim_date", ["conformed, role-playing", "(sale, snapshot, reading, plan)"],
             fc=AQUA_T)
    dm = box(ax, 6.6, 6.2, 3.8, 1.6, "mart.dim_medicine", ["conformed, SCD-2 (is_current)", "ABC class, cold chain,",
                                                          "lead time, review cycle"], fc=AQUA_T)
    dw = box(ax, 6.6, 4.3, 3.8, 1.5, "inv.dim_warehouse", ["conformed: WH001-WH006", "(+ -1 UNKNOWN member)"], fc=AQUA_T)
    # mart facts
    sdi = box(ax, 0.2, 6.6, 5.4, 3.1, "SDI mart (Phase 1)  mart.*", [
        "fact_sales  (transaction)", "fact_hospital_demand  (forecast vs consumed)",
        "-> demand signal: sales trend,", "   hospital trend, hospital share", "   net sales, gross margin"], fc=CORAL_L, ec=CORAL)
    ier = box(ax, 0.2, 2.8, 5.4, 3.4, "IER mart (Phase 2)  inv.*", [
        "fact_inventory_snapshot  (lot x day)", "agg_stock_daily  (outbound, stock value)",
        "fact_inbound_shipment  (OTIF, transit LT)", "fact_production_batch  (order->release LT)",
        "-> d, sd_d, LT, sd_LT, FEFO lots"], fc=CORAL_L, ec=CORAL)
    trc = box(ax, 0.2, 0.2, 5.4, 2.3, "TRC mart (Phase 3)  trc.*", [
        "fact_excursion_event  (episode)", "fact_shipment_traceability  (verdict)",
        "-> exposed packs / value, QA hold"], fc=CORAL_L, ec=CORAL)
    # constellation tables
    pos = box(ax, 11.3, 7.4, 5.5, 2.3, "con.fact_inventory_position_weekly", [
        "PERIODIC SNAPSHOT: week x warehouse x medicine", "outbound, demand, receipts, end-of-week stock,",
        "expiry buckets, waste, stock-out days,", "excursions, value exposed"], fc=CON_FILL, ec=CORAL, tc="white")
    plan = box(ax, 11.3, 4.4, 5.5, 2.7, "con.fact_replenishment_plan", [
        "one plan per refresh: warehouse x medicine", "ABC service level -> z, SS, ROP, order-up-to S",
        "FEFO waste, QA hold, position, transfers", "action + priority + reason"], fc=CON_FILL, ec=CORAL, tc="white")
    lot = box(ax, 11.3, 2.4, 5.5, 1.7, "con.fact_lot_expiry_forecast", ["FEFO sell-down per lot, 180-day horizon"],
              fc=CON_FILL, ec=CORAL, tc="white")
    kpi = box(ax, 11.3, 0.2, 5.5, 1.9, "con.agg_enterprise_kpi_monthly", [
        "turns, days of inventory, fill rate, stock-out,", "waste, OTIF, excursions (all marts, monthly)"],
              fc=CON_FILL, ec=CORAL, tc="white")
    for fact in (sdi, ier, trc):
        fy = fact[1] + fact[3] / 2
        for d in (dd, dm, dw):
            line(ax, (fact[0] + fact[2], fy), (d[0], d[1] + d[3] / 2), color=AQUA, lw=0.9)
    for c in (pos, plan, lot, kpi):
        for d in (dd, dm, dw):
            line(ax, (d[0] + d[2], d[1] + d[3] / 2), (c[0], c[1] + c[3] / 2), color=CORAL_T, lw=0.9)
    ax.text(8.5, 3.6, "DRILL-ACROSS\naggregate each fact to the\ncommon grain FIRST, then join\non conformed keys "
                      "(no fan-out)", ha="center", va="top", fontsize=9.2, color=CORAL, weight="bold", family="monospace")
    ax.text(8.5, 1.4, "published to Postgres bi_con.*\n-> 360° Inventory Intelligence", ha="center", fontsize=9,
            color=MUTED, style="italic")
    fig.savefig(OUT / "p4_constellation.png", bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print("wrote p4_constellation.png")


def workflow() -> None:
    fig, ax = plt.subplots(figsize=(17, 9.6), dpi=150)
    ax.set_xlim(0, 17); ax.set_ylim(0, 9.6); ax.axis("off")
    ax.text(0.2, 9.5, "Phase 4 - master_constellation: one orchestrated workflow over every phase DAG", fontsize=12.5,
            weight="bold", color=CORAL, va="top")
    st = box(ax, 0.2, 6.4, 2.9, 2.2, "start_refresh", ["@task.branch on params", "mode / refresh_id",
                                                        "none: straight to", "the sensors"], fc=AQUA_T)
    rt = box(ax, 4.5, 7.6, 3.4, 1.5, "realtime simulator", ["con_realtime_simulator", "5 threads + clock, 13 ticks"],
             fc=CORAL_L, ec=CORAL)
    bt = box(ax, 4.5, 5.8, 3.4, 1.5, "batch oversampling", ["sdi_oversampling", "(TriggerDagRunOperator)"], fc=CORAL_L, ec=CORAL)
    ph = box(ax, 8.7, 5.6, 4.0, 3.5, "phase DAGs (assets)", [
        "sdi_batch_pipeline -> sdi_bi_refresh", "ier_inventory_pipeline -> ier_bi_refresh",
        "trc_telemetry_microbatch (2 min)", "trc_traceability_pipeline -> trc_bi_refresh",
        "each: deadline + retries", "+ on_retry -> ops.sla_event"], fc=AQUA_L)
    se = box(ax, 13.4, 5.6, 3.4, 3.5, "cross-mart sensors", ["wait_sdi_mart", "wait_ier_mart", "wait_trc_mart",
                                                             "@task.sensor, reschedule", "exact batch label in",
                                                             "bi*.refresh_log"], fc=AQUA_T)
    nl = chr(10)
    steps = [(f"check_constellation{nl}_needed", "short-circuit"), (f"build_{nl}constellation", "pool duckdb_mart"),
             (f"reconcile_{nl}constellation", "con = sources"), (f"run_constellation{nl}_query_layer", "CON_ASSET"),
             (f"publish_{nl}bi_con", "1 transaction"), (f"reconcile_{nl}bi_con", "pg = duck"),
             (f"capture_bi_query{nl}_stats + storage", "ops metrics"), (f"sla_check_and{nl}_summary", "CON_BI_ASSET")]
    x, prev = 0.2, None
    for name, sub in steps:
        hot = "constellation" in name
        b = box(ax, x, 2.4, 1.85, 1.9, name, [sub], fc=CON_FILL if hot else CORAL_L, ec=CORAL, fs=7.8, tfs=7.8,
                tc="white" if hot else INK)
        if prev:
            line(ax, (prev[0] + prev[2], 3.35), (b[0], 3.35), color=CORAL, lw=1.5, head=True)
        prev, x = b, x + 2.09
    line(ax, (st[0] + st[2], 8.0), (rt[0], 8.35), color=CORAL, lw=1.5, head=True, label="mode=realtime", dy=0.15)
    line(ax, (st[0] + st[2], 7.0), (bt[0], 6.55), color=CORAL, lw=1.5, head=True, label="refresh_id", dy=-0.55)
    line(ax, (rt[0] + rt[2], 8.35), (ph[0], 7.9), color=AQUA, lw=1.5, head=True)
    line(ax, (bt[0] + bt[2], 6.55), (ph[0], 6.9), color=AQUA, lw=1.5, head=True)
    line(ax, (ph[0] + ph[2], 7.35), (se[0], 7.35), color=AQUA, lw=1.5, head=True)
    line(ax, (se[0] + se[2] / 2, se[1]), (1.12, 4.3), color=CORAL, lw=1.5, head=True, label="all 3 marts published the label",
         dy=0.05)
    box(ax, 0.2, 0.2, 16.6, 1.7, "schedule  ·  SLA  ·  retries", [
        "AssetOrTimeSchedule: daily 04:00 OR when BI_ASSET & INV_BI_ASSET & TRC_BI_ASSET are all updated  ·  max_active_runs 1",
        "Deadline Alerts per DAG (DAGRUN_QUEUED_AT + interval, async callback -> ops.sla_event)  ·  task SLA targets checked at the end",
        "RETRY_POLICY for every DAG: 3 retries, 20 s exponential back-off, max 5 min  ·  every retry logged (TASK_RETRY)"],
        fc="white", ec=AQUA, fs=8.6)
    fig.savefig(OUT / "p4_master_workflow.png", bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print("wrote p4_master_workflow.png")


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    constellation()
    workflow()
