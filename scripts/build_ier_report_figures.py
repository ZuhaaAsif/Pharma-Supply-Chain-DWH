"""Crops the report figures from the refresh-2 dashboard screenshots (docs/dashboards/p2/r2) into docs/report_latex_ier/."""
from __future__ import annotations

from pathlib import Path

from PIL import Image

ROOT = Path(__file__).resolve().parents[1]
SRC, OUT = ROOT / "docs" / "dashboards" / "p2" / "r2", ROOT / "docs" / "report_latex_ier"
CROPS = {  # (file, box in screenshot pixels: left, top, right, bottom)
    "fig_A_r2.png": ("ier_A_stock.png", (0, 485, 1920, 1275)),
    "fig_B_r2.png": ("ier_B_expiry.png", (0, 485, 1920, 1580)),
    "fig_C_r2.png": ("ier_C_fefo.png", (0, 250, 1920, 860)),
    "fig_overview_r2.png": ("ier_0_overview.png", (0, 100, 1920, 1200)),
}

if __name__ == "__main__":
    for name, (src, box) in CROPS.items():
        im = Image.open(SRC / src).convert("RGB").crop(box)
        im.save(OUT / name, optimize=True)
        print("wrote", name, im.size)
