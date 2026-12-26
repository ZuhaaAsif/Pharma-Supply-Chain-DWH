"""
Crops the report figures for Milestone.5.CON.Report out of the REAL Grafana screenshots (docs/dashboards/p4/<stage>/,
captured by scripts/dashboards/capture_screens.py <stage> --phase 4) and copies the pixel-art title banner.

    python scripts/reports/build_con_report_figures.py            # stage r2 (after refresh 2)
    python scripts/reports/build_con_report_figures.py r1
"""
from __future__ import annotations

import shutil
import sys
from pathlib import Path

from PIL import Image

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "docs" / "report_latex_con"
# y ranges (px, 1920-wide full-page screenshots); the dashboard layout is generated, so these are stable
CROPS = {
    "con_1_360": {"fig_360_top": (0, 770), "fig_360_pulse": (775, 1465), "fig_360_actions": (1465, 2245),
                  "fig_360_supply": (2240, 2925), "fig_360_expiry": (2920, 3605), "fig_360_refresh": (3610, 4170)},
    "con_2_de": {"fig_de_top": (0, 665), "fig_de_workflow": (670, 1465), "fig_de_sla": (1465, 2165),
                 "fig_de_sim": (2160, 2525), "fig_de_query": (2520, 2905)},
}


def main(stage: str = "r2") -> None:
    src = ROOT / "docs" / "dashboards" / "p4" / stage
    OUT.mkdir(parents=True, exist_ok=True)
    for shot, crops in CROPS.items():
        im = Image.open(src / f"{shot}.png").convert("RGB")
        for name, (y0, y1) in crops.items():
            im.crop((0, y0, im.width, min(y1, im.height))).save(OUT / f"{name}.png", optimize=True)
            print("  ", name)
    for f in ("airflow_master_grid.png",):
        shutil.copy(src / f, OUT / f"fig_{f}")
    shutil.copy(ROOT / "grafana" / "assets" / "phase4" / "hero_calm.png", OUT / "art_hero.png")
    shutil.copy(ROOT / "grafana" / "assets" / "phase4" / "banner_watch.png", OUT / "art_banner.png")
    for f in ("p4_constellation.png", "p4_master_workflow.png"):
        shutil.copy(ROOT / "docs" / "diagrams" / f, OUT / f)
    print("figures ->", OUT)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "r2")
