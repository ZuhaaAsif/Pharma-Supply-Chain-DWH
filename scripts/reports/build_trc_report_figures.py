"""
Renders the Phase-3 report / video figures from the panel query results saved after each stage
(docs/evidence/p3/<stage>/panels/*.csv, written by scripts/dashboards/run_panel_queries.py). The numbers are exactly the
ones the Grafana panels show; the layout is a static re-draw for print (Grafana screenshots of the running stack
come from scripts/dashboards/capture_screens.py --phase 3 and go to docs/dashboards/p3/<stage>/).

    python scripts/reports/build_trc_report_figures.py [--stage r2]
      -> docs/report_latex_trc/fig_{overview,A,B,C}_<stage>.png  and  docs/dashboards/p3/preview/<stage>_*.png
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.colors import BoundaryNorm, ListedColormap  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
DASH = ROOT / "grafana" / "trc_dashboards"
NAVY, MUTED, GRID = "#1F3A5F", "#5f5e5a", "#e6e4de"
BLUE, LIGHT, GREEN, AMBER, ORANGE, RED, VIOLET = "#2a78d6", "#8ab4f8", "#1baf7a", "#fab219", "#eb6834", "#d03b3b", "#6250d6"
STATUS = {"Intact": "#0ca30c", "Excursion - QA review": ORANGE, "Excursion - reject candidate": RED, "No telemetry": "#9a9890"}
SEV = {"Critical": RED, "Major": ORANGE, "Minor": AMBER}
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9, "axes.edgecolor": "#bdbbb4", "axes.titleweight": "bold",
                     "axes.titlesize": 10, "axes.titlecolor": NAVY, "axes.spines.top": False, "axes.spines.right": False})


def panel(stage: str, uid: str, title_prefix: str) -> pd.DataFrame:
    d = json.loads((DASH / f"{uid}.json").read_text())
    p = next(p for p in d["panels"] if p.get("title", "").startswith(title_prefix))
    return pd.read_csv(ROOT / "docs" / "evidence" / "p3" / stage / "panels" / f"{uid}__{p['id']:02d}.csv")


def grid(ax, axis="y"):
    ax.grid(axis=axis, color=GRID, lw=0.8)
    ax.set_axisbelow(True)


def bars(ax, df, cat, cols, colors, title, unit="", horizontal=False, stacked=False, fmt="{:.1f}"):
    x = np.arange(len(df))
    n = len(cols)
    w = 0.8 / (1 if stacked else n)
    bottom = np.zeros(len(df))
    for i, (c, col) in enumerate(zip(cols, colors)):
        v = pd.to_numeric(df[c], errors="coerce").fillna(0).to_numpy()
        pos = x if stacked else x - 0.4 + w / 2 + i * w
        if horizontal:
            r = ax.barh(pos, v, w, left=bottom if stacked else None, color=col, label=c, edgecolor="white", lw=0.6)
        else:
            r = ax.bar(pos, v, w, bottom=bottom if stacked else None, color=col, label=c, edgecolor="white", lw=0.6)
        if not stacked and len(df) <= 8:
            ax.bar_label(r, labels=[fmt.format(t) for t in v], fontsize=7, padding=1.5, color=MUTED)
        if stacked:
            bottom = bottom + v
    (ax.set_yticks if horizontal else ax.set_xticks)(x)
    (ax.set_yticklabels if horizontal else ax.set_xticklabels)(df[cat].astype(str), fontsize=8)
    ax.set_title(title, loc="left")
    if unit:
        (ax.set_xlabel if horizontal else ax.set_ylabel)(unit, color=MUTED)
    grid(ax, "x" if horizontal else "y")
    if n > 1:
        ax.legend(frameon=False, fontsize=7.5, ncol=min(n, 4), loc="upper left", bbox_to_anchor=(0, -0.12 if not horizontal else -0.08))


BAND_BOUNDS = [-1e9, 50, 80, 100.0001, 125, 1e9]
BAND_COLORS = ["#cfe9cf", "#7cc47c", AMBER, ORANGE, RED]
CMAP, NORM = ListedColormap(BAND_COLORS), BoundaryNorm(BAND_BOUNDS, len(BAND_COLORS))


def heat(ax, df, row, col, val, title, max_rows=24, label_every=1):
    order = list(dict.fromkeys(df[col]))
    m = df.pivot_table(index=row, columns=col, values=val, aggfunc="max").reindex(columns=order)
    if len(m) > max_rows:
        m = m.loc[m.max(axis=1).sort_values(ascending=False).index[:max_rows]].sort_index()
    data = np.ma.masked_invalid(m.to_numpy(dtype=float))
    ax.imshow(data, aspect="auto", cmap=CMAP, norm=NORM, interpolation="nearest")
    ax.set_yticks(range(len(m)))
    ax.set_yticklabels([str(i)[:58] for i in m.index], fontsize=6.4)
    ticks = list(range(0, len(order), label_every))
    ax.set_xticks(ticks)
    ax.set_xticklabels([order[i] for i in ticks], fontsize=6.2, rotation=90)
    for (i, j), v in np.ndenumerate(m.to_numpy(dtype=float)):
        if not np.isnan(v) and v > 100 and len(order) <= 40:
            ax.text(j, i, f"{v:.0f}", ha="center", va="center", fontsize=5.6, color="white", weight="bold")
    ax.set_title(title, loc="left")
    ax.spines[:].set_visible(False)


def legend_band(fig, y=0.005):
    labels = ["0-50 band centre", "50-80 in band", "80-100 near limit", "100-125 excursion", ">125 severe excursion"]
    handles = [plt.Rectangle((0, 0), 1, 1, color=c) for c in BAND_COLORS]
    fig.legend(handles, labels, loc="lower center", ncol=5, frameon=False, fontsize=7.5, bbox_to_anchor=(0.5, y),
               title="cell = % of the medicine's tolerance band used (max per bucket)", title_fontsize=7.5)


def fig_overview(stage: str, out: Path):
    fig = plt.figure(figsize=(13.5, 4.3), dpi=170)
    gs = fig.add_gridspec(1, 3, wspace=0.28)
    perf = panel(stage, "trc-bi-overview", "Carrier delivery performance")
    bars(fig.add_subplot(gs[0]), perf, "Load", ["OTIF %", "On time %", "In full %"], [BLUE, LIGHT, GREEN],
         "Delivery performance, newest quarter (%)")
    cost = panel(stage, "trc-bi-overview", "Freight cost efficiency")
    bars(fig.add_subplot(gs[1]), cost, "Load", ["USD per pack", "USD per 1,000 pack-miles"], [VIOLET, "#b3a8f0"],
         "Freight cost efficiency (USD)", fmt="{:.3f}")
    exc = panel(stage, "trc-bi-overview", "Excursion episodes in the newest quarter")
    bars(fig.add_subplot(gs[2]), exc, "Load", ["Warehouse zones", "In transit", "of which Critical"], [LIGHT, ORANGE, RED],
         "Excursion episodes, newest quarter", fmt="{:.0f}")
    fig.savefig(out, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def fig_a(stage: str, out: Path):
    z = panel(stage, "trc-bi-heatmaps", "Zone temperature heatmap")
    v = panel(stage, "trc-bi-heatmaps", "Vehicle temperature heatmap")
    nz, nv = z["Zone"].nunique(), (v["Vehicle"].nunique() if len(v) else 0)
    fig = plt.figure(figsize=(13.5, 2.2 + 0.2 * nz + 0.26 * max(nv, 3)), dpi=170)
    gs = fig.add_gridspec(2, 1, height_ratios=[nz + 6, max(nv, 3) + 6], hspace=0.55)
    heat(fig.add_subplot(gs[0]), z, "Zone", "bucket", "idx",
         "A1  Warehouse zones - temperature, 6-hour buckets, last 7 days of the live stream")
    if len(v):
        v["Vehicle"] = (v["Vehicle"].str.replace(r"\s+\[.*$", "", regex=True)
                        .str.replace(r" · (\w+)[^·]*· ", r" · \1 · ", regex=True))
        heat(fig.add_subplot(gs[1]), v, "Vehicle", "trip_hour", "idx",
             "A2  In-transit vehicles reporting in the last 7 days - temperature by hour on the road", max_rows=30,
             label_every=6)
    legend_band(fig, y=-0.04)
    fig.savefig(out, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def fig_b(stage: str, out: Path):
    fig = plt.figure(figsize=(13.5, 8.2), dpi=170)
    gs = fig.add_gridspec(2, 2, hspace=0.55, wspace=0.3)
    o = panel(stage, "trc-bi-carriers", "OTIF / on time / in full by carrier")
    o["Carrier"] = o["Carrier"].str.split().str[0]
    bars(fig.add_subplot(gs[0, 0]), o, "Carrier", ["OTIF %", "On time %", "In full %"], [BLUE, LIGHT, GREEN],
         "B1  OTIF / on time / in full by carrier (%)")
    f = panel(stage, "trc-bi-carriers", "Freight cost per pack by carrier x mode")
    f = f.iloc[::-1]
    ax = fig.add_subplot(gs[0, 1])
    bars(ax, f, "Carrier · mode", ["USD per pack"], [VIOLET], "B2  Freight cost per pack by carrier x mode (USD)",
         horizontal=True, fmt="{:.3f}")
    for i, val in enumerate(pd.to_numeric(f["USD per pack"])):
        ax.text(val, i, f" {val:.3f}", va="center", fontsize=7, color=MUTED)
    m = panel(stage, "trc-bi-carriers", "OTIF % by carrier (monthly)")
    ax = fig.add_subplot(gs[1, 0])
    m["time"] = pd.to_datetime(m["time"])
    for i, (k, g) in enumerate(m.groupby("metric")):
        g = g.sort_values("time")
        g = g[g.time >= g.time.max() - pd.DateOffset(months=18)]
        ax.plot(g.time, g.value.rolling(3, min_periods=1).mean(), lw=1.8, label=k,
                color=[BLUE, ORANGE, GREEN, "#eda100", "#e87ba4", VIOLET][i % 6])
    ax.set_title("B3  OTIF % by carrier, last 18 months (3-month rolling)", loc="left")
    import matplotlib.dates as mdates
    ax.xaxis.set_major_locator(mdates.MonthLocator(interval=3))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %y"))
    ax.legend(frameon=False, fontsize=7, ncol=3, loc="upper left", bbox_to_anchor=(0, -0.12))
    grid(ax)
    r = panel(stage, "trc-bi-carriers", "Why lines missed OTIF")
    piv = r.pivot_table(index="Reason", columns="carrier", values="lines", aggfunc="sum").fillna(0)
    piv = piv.loc[piv.sum(axis=1).sort_values().index].reset_index()
    bars(fig.add_subplot(gs[1, 1]), piv, "Reason", list(piv.columns[1:]),
         [BLUE, ORANGE, GREEN, "#eda100", "#e87ba4"][: len(piv.columns) - 1],
         "B4  Lines that missed OTIF by reason x carrier", horizontal=True, stacked=True)
    fig.savefig(out, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def fig_c(stage: str, out: Path):
    fig = plt.figure(figsize=(13.5, 4.2), dpi=170)
    gs = fig.add_gridspec(1, 3, wspace=0.35, width_ratios=[0.8, 0.8, 2.1])
    pie = panel(stage, "trc-bi-overview", "Cold-chain verdict of monitored shipments")
    ax = fig.add_subplot(gs[0])
    ax.pie(pie.Shipments, colors=[STATUS.get(s, "#ccc") for s in pie.Status], startangle=90,
           wedgeprops=dict(width=0.42, edgecolor="white"))
    ax.legend([f"{s}: {n:,}" for s, n in zip(pie.Status, pie.Shipments)], frameon=False, fontsize=7, loc="upper center",
              bbox_to_anchor=(0.5, 0.04))
    ax.set_title("C1  Verdict of shipments", loc="left")
    sev = panel(stage, "trc-bi-traceability", "Excursions by severity and asset type")
    bars(fig.add_subplot(gs[1]), sev, "Severity", ["Warehouse zone", "In transit"], [LIGHT, ORANGE],
         "C2  Episodes by severity", stacked=True)
    tr = panel(stage, "trc-bi-traceability", "Shipments with an excursion - full trace")
    ax = fig.add_subplot(gs[2])
    ax.axis("off")
    ax.set_title("C3  Shipments with an in-transit excursion - batch to warehouse trace", loc="left")
    if len(tr):
        cols = ["Dispatched", "Shipment", "From plant", "Vehicle", "Carrier", "To", "Max C", "Excursion min", "Verdict"]
        t = tr[cols].copy()
        t["From plant"] = t["From plant"].str.replace("Clarity Pharma ", "", regex=False)
        t["Verdict"] = t["Verdict"].str.replace("Excursion - ", "", regex=False)
        t["Max C"] = t["Max C"].map(lambda v: f"{v:.1f}")
        t["Excursion min"] = t["Excursion min"].map(lambda v: f"{v:.0f}")
        tb = ax.table(cellText=t.head(9).values, colLabels=cols, loc="upper center", cellLoc="left", colLoc="left")
        tb.auto_set_font_size(False)
        tb.set_fontsize(7)
        tb.scale(1, 1.35)
        for (r, c), cell in tb.get_celld().items():
            cell.set_edgecolor("#dddddd")
            if r == 0:
                cell.set_facecolor(NAVY)
                cell.set_text_props(color="white", weight="bold")
            elif c == len(cols) - 1:
                cell.set_facecolor({"reject candidate": "#f6c7c7", "QA review": "#fbd9c4"}.get(t.iloc[r - 1]["Verdict"], "white"))
        tb.auto_set_column_width(list(range(len(cols))))
    else:
        ax.text(0.02, 0.8, "No in-transit excursion in this load (the base data has none).", fontsize=9, color=MUTED)
    fig.savefig(out, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def fig_de(stage: str, out: Path):
    """Preview of the Phase-3 panels of the DE streaming dashboard (ops.trc_microbatch_log)."""
    import psycopg2
    import sys
    sys.path.insert(0, str(ROOT))
    from pipeline import config
    with psycopg2.connect(config.PG_DSN) as c:
        mb = pd.read_sql("SELECT microbatch_id, batch_labels, readings, backlog_rows, temp_breaches + hum_breaches AS breaches, "
                         "excursions_opened, processing_s, rows_per_s FROM ops.trc_microbatch_log ORDER BY 1", c)
    fig = plt.figure(figsize=(13.5, 4.6), dpi=170)
    gs = fig.add_gridspec(1, 2, wspace=0.25)
    ax = fig.add_subplot(gs[0])
    ax.bar(mb.microbatch_id, mb.readings, color=BLUE, label="Readings in micro-batch")
    ax.plot(mb.microbatch_id, mb.backlog_rows, color=ORANGE, marker="o", ms=3, lw=1.6, label="Backlog after")
    ax.set_title("Readings per micro-batch and backlog (backfill drains in bounded steps)", loc="left")
    ax.set_xlabel("micro-batch #", color=MUTED)
    ax.legend(frameon=False, fontsize=7.5)
    grid(ax)
    ax = fig.add_subplot(gs[1])
    ax.bar(mb.microbatch_id, mb.breaches, color=RED, label="Breach readings")
    ax.bar(mb.microbatch_id, mb.excursions_opened, color=AMBER, label="Episodes opened", width=0.5)
    ax2 = ax.twinx()
    ax2.plot(mb.microbatch_id, mb.rows_per_s, color=VIOLET, lw=1.4, label="Readings / s")
    ax2.spines["right"].set_visible(True)
    ax.set_title(f"Breaches, episodes and throughput ({mb.readings.sum():,} readings, "
                 f"{mb.readings.sum() / mb.processing_s.sum():,.0f}/s)", loc="left")
    ax.legend(frameon=False, fontsize=7.5, loc="upper left")
    ax2.legend(frameon=False, fontsize=7.5, loc="upper right")
    grid(ax)
    fig.savefig(out, bbox_inches="tight", facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="r2")
    a = ap.parse_args()
    rep = ROOT / "docs" / "report_latex_trc"
    prev = ROOT / "docs" / "dashboards" / "p3" / "preview"
    rep.mkdir(parents=True, exist_ok=True)
    prev.mkdir(parents=True, exist_ok=True)
    for name, fn in (("overview", fig_overview), ("A", fig_a), ("B", fig_b), ("C", fig_c), ("de", fig_de)):
        fn(a.stage, rep / f"fig_{name}_{a.stage}.png")
        (prev / f"{a.stage}_{name}.png").write_bytes((rep / f"fig_{name}_{a.stage}.png").read_bytes())
        print("wrote", f"fig_{name}_{a.stage}.png")
