"""Draws docs/diagrams/m2_bi_flow.png - the automated refresh chain added in Milestone 2."""
from __future__ import annotations

from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

OUT = Path(__file__).resolve().parents[1] / "docs" / "diagrams" / "m2_bi_flow.png"
NAVY, INK, MUTED, NEW, OLD, ASSET = "#1F3A5F", "#1b1b1b", "#5f5e5a", "#e7f3ec", "#eef2f7", "#fff4d6"


def box(ax, x, y, w, h, title, lines=(), fc=OLD, ec=NAVY):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.12", fc=fc, ec=ec, lw=1.4))
    ax.text(x + w / 2, y + h - 0.28, title, ha="center", va="top", fontsize=11.5, weight="bold", color=NAVY)
    for i, ln in enumerate(lines):
        ax.text(x + 0.18, y + h - 0.78 - i * 0.36, ln, ha="left", va="top", fontsize=9.2, color=INK)


def arrow(ax, a, b, label="", dashed=False, color=NAVY, dy=0.16):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=16, lw=1.6, color=color,
                                 linestyle="--" if dashed else "-", shrinkA=2, shrinkB=2))
    if label:
        ax.text((a[0] + b[0]) / 2, (a[1] + b[1]) / 2 + dy, label, ha="center", va="bottom", fontsize=8.8, color=MUTED,
                style="italic", bbox=dict(fc=ASSET, ec="#d9b44a", boxstyle="round,pad=0.25", lw=0.8))


fig, ax = plt.subplots(figsize=(16, 6.6), dpi=150)
ax.set_xlim(0, 16); ax.set_ylim(0, 6.6); ax.axis("off")
box(ax, 0.2, 3.3, 2.7, 2.6, "sdi_oversampling", ["plan_refresh", "generate (1 quarter, 7 files)", "quality_check", "publish"])
box(ax, 3.9, 3.1, 3.4, 3.0, "sdi_batch_pipeline", ["watch_landing_zone (file watcher)", "ingest_to_ods  x7 (FastAPI)",
                                                   "validate_to_staging (R1-R8)", "build_star_schema (DuckDB)",
                                                   "reconcile_counts", "run_query_layer (OLAP catalog)"])
box(ax, 3.9, 0.35, 3.4, 1.9, "sdi_stream_ingest", ["replay IoT micro-batches", "POST /ingest/stream/iot", "throughput / latency log"])
box(ax, 8.4, 3.1, 3.3, 3.0, "sdi_bi_refresh   (NEW)", ["publish_bi_layer", "   DuckDB gold -> Postgres bi.*", "   one transaction",
                                                         "reconcile_bi (bi = mart)", "capture_bi_query_stats", "bi_summary"], fc=NEW)
box(ax, 12.7, 3.6, 3.1, 2.5, "Postgres bi.*   (NEW)", ["sales_monthly, hospital_monthly", "medicine", "refresh_log, kpi_history",
                                                        "top_movers_history"], fc=NEW)
box(ax, 12.7, 0.35, 3.1, 2.6, "Grafana", ["BI 0  Overview & refresh history", "BI A  Hospital forecast vs actual",
                                          "BI B  Channel revenue & margin", "BI C  Fast vs slow movers",
                                          "DE 1-4 (Milestone 1)"], fc=NEW)
arrow(ax, (2.9, 4.6), (3.9, 4.6), "LANDING_ASSET")
arrow(ax, (2.2, 3.3), (3.9, 1.3), "STREAM_ASSET", dy=0.05)
arrow(ax, (7.3, 4.6), (8.4, 4.6), "MART_ASSET")
arrow(ax, (11.7, 4.85), (12.7, 4.85), "COPY")
arrow(ax, (14.25, 3.6), (14.25, 2.95), "SQL, auto-refresh 30 s", dy=-0.05)
arrow(ax, (7.3, 1.3), (12.7, 1.3), "ops.* metrics", dashed=True, color=MUTED)
ax.text(0.2, 6.45, "Milestone 2 - fully automated refresh chain: only sdi_oversampling is triggered, Airflow Assets start everything after it",
        fontsize=12.5, weight="bold", color=NAVY, va="top")
OUT.parent.mkdir(parents=True, exist_ok=True)
fig.savefig(OUT, bbox_inches="tight", facecolor="white")
print("wrote", OUT)
