"""
Phase 4 visual identity - retro, atmospheric pixel art for the 360-degree dashboards, report and video.

Style: 16-bit scenes rendered at low resolution with a LIMITED palette, shaded only by ordered (Bayer) dithering,
stippling and halftone grain - never smooth gradients - then upscaled with hard pixel edges. High-contrast
silhouettes in layered depth (sky, sun/moon, clouds, ridges, pines, cold-storage warehouses, reefer truck, reeds).

Colour: two hues only - PANTONE 16-1546 Living Coral (#FF6F61) and PANTONE 14-4812 Aqua Splash (#85CED1) - with
their tints and shades (deep aqua-navy shadows, warm cream highlights).

Moods (the 360 dashboard swaps the banner after every refresh, see pipeline/constellation/publish.py):
  calm   aqua night  - the network is healthy
  watch  coral dusk  - action needed (expedite / QA hold lines in the latest plan)
  alert  coral storm - many priority-1 actions; rain stippling

    python scripts/dashboards/build_pixel_art.py      -> grafana/assets/phase4/*.png  (+ docs/report_latex_con/art/)
"""
from __future__ import annotations

import math
from pathlib import Path

import numpy as np
from PIL import Image

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "grafana" / "assets" / "phase4"

HEX = {
    "abyss": "#0B1F26", "deep": "#123A44", "teal": "#2F6E75", "aqua": "#85CED1", "mist": "#C4E8E9",
    "cream": "#F7EBDD", "coral": "#FF6F61", "ember": "#C2493F", "wine": "#5E2830",
}
PAL = {k: tuple(int(v[i:i + 2], 16) for i in (1, 3, 5)) for k, v in HEX.items()}
RAMPS = {
    "night_sky": ["abyss", "deep", "teal", "aqua"],
    "dusk_sky": ["deep", "wine", "ember", "coral", "cream"],
    "storm_sky": ["abyss", "deep", "wine", "ember"],
    "cool": ["abyss", "deep", "teal", "aqua", "mist", "cream"],
    "warm": ["wine", "ember", "coral", "cream"],
}
BAYER = (np.array([[0, 8, 2, 10], [12, 4, 14, 6], [3, 11, 1, 9], [15, 7, 13, 5]]) + 0.5) / 16.0


class Canvas:
    def __init__(self, w: int, h: int, seed: int = 7):
        self.w, self.h = w, h
        self.img = np.zeros((h, w, 3), np.uint8)
        self.rng = np.random.default_rng(seed)
        self.yy, self.xx = np.mgrid[0:h, 0:w]
        self.bayer = BAYER[self.yy % 4, self.xx % 4]

    # -------------------------------------------------- dithering primitives
    def ramp_fill(self, value: np.ndarray, ramp: str, mask: np.ndarray | None = None, grain: float = 0.0) -> None:
        """value in [0, 1] -> position on the ramp, quantised with ordered dither (+ optional halftone grain)."""
        cols = np.array([PAL[c] for c in RAMPS[ramp]], np.uint8)
        v = np.clip(value, 0, 1) * (len(cols) - 1)
        if grain:
            v = v + self.rng.normal(0, grain, v.shape)
        idx = np.clip(np.floor(v + self.bayer), 0, len(cols) - 1).astype(int)
        m = np.ones((self.h, self.w), bool) if mask is None else mask
        self.img[m] = cols[idx[m]]

    def solid(self, color: str, mask: np.ndarray) -> None:
        self.img[mask] = PAL[color]

    def stipple(self, color: str, mask: np.ndarray, density: float) -> None:
        """Sparse alternating-pixel texture (density 0..1), Bayer-ordered so it reads as a pattern, not noise."""
        self.img[mask & (self.bayer < density)] = PAL[color]

    def noise1d(self, n: int, octaves: int = 4, seed_off: int = 0) -> np.ndarray:
        rng = np.random.default_rng(1000 + seed_off)
        out = np.zeros(n)
        for o in range(octaves):
            k = 2 ** o * 3
            pts = rng.random(k + 2)
            x = np.linspace(0, k, n)
            i = np.floor(x).astype(int)
            f = x - i
            f = f * f * (3 - 2 * f)
            out += (pts[i] * (1 - f) + pts[i + 1] * f) / 2 ** o
        return out / out.max()

    def save(self, path: Path, scale: int) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        Image.fromarray(self.img).resize((self.w * scale, self.h * scale), Image.NEAREST).save(path, optimize=True)


# ------------------------------------------------------------------ scene elements
def sky(c: Canvas, mood: str, horizon: int) -> None:
    t = np.clip(c.yy / max(horizon, 1), 0, 1)
    if mood == "calm":
        c.ramp_fill(t ** 1.4 * 0.95, "night_sky", grain=0.08)
        stars = (c.rng.random((c.h, c.w)) < 0.006) & (c.yy < horizon * 0.7)
        c.solid("mist", stars)
        c.solid("cream", stars & (c.rng.random((c.h, c.w)) < 0.35))
    elif mood == "watch":
        c.ramp_fill(t ** 1.1, "dusk_sky", grain=0.07)
    else:
        c.ramp_fill(t ** 1.3 * 0.9, "storm_sky", grain=0.12)


def disc(c: Canvas, cx: float, cy: float, r: float, mood: str) -> None:
    d = np.hypot(c.xx - cx, (c.yy - cy) * 1.0)
    halo = (d < r * 2.6) & (d >= r)
    v = 1 - (d - r) / (r * 1.6)
    ramp = "cool" if mood == "calm" else "warm"
    base = c.img.copy()
    c.ramp_fill(np.clip(v, 0, 1) * (0.55 if mood == "calm" else 0.75), ramp, mask=halo & (c.bayer < np.clip(v, 0, 1) * 0.9))
    c.img[~halo] = base[~halo]
    core = d < r
    c.solid("cream", core)
    if mood == "calm":    # moon craters as stippled shade
        cr = (np.hypot(c.xx - (cx - r * 0.3), c.yy - (cy - r * 0.2)) < r * 0.28) | \
             (np.hypot(c.xx - (cx + r * 0.35), c.yy - (cy + r * 0.3)) < r * 0.2)
        c.stipple("mist", core & cr, 0.6)
    else:                  # sun banded by horizontal stripes of cloud
        band = core & (((c.yy - int(cy)) % 5) == 4) & (c.yy > cy)
        c.solid("coral", band)


def clouds(c: Canvas, y0: int, y1: int, mood: str, seed: int, n: int = 4) -> None:
    """Puffy cloud clusters (overlapping ellipses), lit from above, dithered at the edges."""
    rng = np.random.default_rng(seed)
    ramp = {"calm": "cool", "watch": "warm", "alert": "storm_sky"}[mood]
    lo, hi = {"calm": (0.18, 0.55), "watch": (0.25, 0.95), "alert": (0.15, 0.7)}[mood]
    for k in range(n):
        cx = (k + 0.3 + rng.random() * 0.4) * c.w / n
        cy = rng.uniform(y0, y1)
        rx, ry = rng.uniform(0.06, 0.11) * c.w, rng.uniform(0.035, 0.06) * c.h
        field = np.zeros((c.h, c.w))
        for _ in range(int(rng.integers(3, 6))):
            ox, oy = rng.uniform(-rx, rx), rng.uniform(-ry * 0.6, ry * 0.2)
            sx, sy = rx * rng.uniform(0.35, 0.7), ry * rng.uniform(0.6, 1.0)
            field = np.maximum(field, 1 - ((c.xx - cx - ox) / sx) ** 2 - ((c.yy - cy - oy) / sy) ** 2)
        m = field > 0
        m &= ~((c.yy > cy + ry * 0.55) & (c.bayer > 0.35))                   # flat, dithered underside
        top = cy - ry * 1.3
        v = lo + (hi - lo) * np.clip(1 - (c.yy - top) / (ry * 2.4), 0, 1)
        c.ramp_fill(v, ramp, mask=m & (c.bayer < 0.2 + field * 3))


def peak(c: Canvas, cx: float, base: float, height: float, width: float, mood: str, seed: int, snow=True) -> np.ndarray:
    """A defined mountain: jagged flanks, lit left face / shaded right face, dithered snow on the upper third."""
    n = c.noise1d(c.w, 6, seed) - 0.5
    x = (np.arange(c.w) - cx) / width
    prof = np.clip(1 - np.abs(x) ** 1.15, 0, 1) + n * 0.18 * np.clip(1 - np.abs(x), 0, 1)
    top = base - height * prof
    m = (c.yy >= top[None, :]) & (c.yy < base)
    ramp = "cool" if mood == "calm" else "warm"
    lit_face = c.xx < cx + n[None, :] * width * 0.15
    depth = np.clip((c.yy - top[None, :]) / height, 0, 1)
    v = np.where(lit_face, 0.62 - depth * 0.35, 0.32 - depth * 0.22) if mood == "calm" else \
        np.where(lit_face, 0.78 - depth * 0.5, 0.42 - depth * 0.35)
    c.ramp_fill(v, ramp, mask=m, grain=0.04)
    if snow:
        line = base - height * (0.62 + 0.12 * (c.noise1d(c.w, 4, seed + 5)[None, :] - 0.5))
        cap = m & (c.yy < line)
        dens = np.clip((line - c.yy) / (height * 0.12), 0, 1)
        snow_lit = cap & lit_face & (c.bayer < 0.25 + dens * 0.8)
        snow_sh = cap & ~lit_face & (c.bayer < 0.1 + dens * 0.45)
        c.solid("cream", snow_lit)
        c.solid("mist" if mood == "calm" else "coral", snow_sh)
    return top


def ridge(c: Canvas, base: float, amp: float, seed: int, ramp: str, light: float, shade: float, snow: bool = False):
    n = c.noise1d(c.w, 5, seed)
    top = base - amp * n
    m = c.yy >= top[None, :]
    depth = np.clip((c.yy - top[None, :]) / (c.h - top[None, :] + 1), 0, 1)
    c.ramp_fill(shade + (light - shade) * (1 - depth) ** 2, ramp, mask=m, grain=0.04)
    return top


def pines(c: Canvas, ground: np.ndarray, count: int, hmin: int, hmax: int, color: str, seed: int, x0=0, x1=None):
    """Tiered pixel pines: 3-4 stacked triangles that widen downwards, one-pixel trunk."""
    rng = np.random.default_rng(seed)
    x1 = x1 or c.w
    for x in sorted(rng.integers(x0, x1, count)):
        h = int(rng.integers(hmin, hmax))
        gy = int(ground[min(x, c.w - 1)])
        tiers = 3 if h < 10 else 4
        th = h / tiers
        for t in range(tiers):
            y_top = gy - h + int(t * th * 0.8)
            for k in range(int(th * 1.3)):
                half = int((k / (th * 1.3)) * (2 + t * 1.2)) + (1 if t else 0) * (k > 0)
                y = y_top + k
                if 0 <= y < c.h:
                    c.img[y, max(0, x - half):min(c.w, x + half + 1)] = PAL[color]
        c.img[max(0, gy - 2):min(c.h, gy), x] = PAL[color]


def lake(c: Canvas, y0: int, y1: int, x1: int, mood: str, moon_x: float) -> None:
    """Still water: mirrored sky tones with horizontal ripple lines; a dithered reflection column under the moon/sun."""
    m = (c.yy >= y0) & (c.yy < y1) & (c.xx < x1 + (c.yy - y0) * 0.6)
    t = (c.yy - y0) / max(y1 - y0, 1)
    ramp = {"calm": "night_sky", "watch": "dusk_sky", "alert": "storm_sky"}[mood]
    c.ramp_fill(0.75 - t * 0.55, ramp, mask=m, grain=0.05)
    ripple = m & ((c.yy - y0) % 3 == 0) & (c.bayer < 0.3)
    c.solid("teal" if mood == "calm" else "ember", ripple)
    width = 3 + (c.yy - y0) * 0.35
    col = m & (np.abs(c.xx - moon_x + np.sin(c.yy * 1.7) * 1.5) < width)
    dens = np.clip(1 - t * 0.9, 0, 1) * 0.7
    c.solid("cream", col & (c.bayer < dens) & ((c.yy - y0) % 2 == 0))
    c.solid("mist" if mood == "calm" else "coral", col & (c.bayer < dens * 0.5) & ((c.yy - y0) % 2 == 1))
    shore = (c.yy == y0) & (c.xx < x1)
    c.solid("aqua" if mood == "calm" else "coral", shore & (c.bayer < 0.5))


def warehouse(c: Canvas, x: int, gy: int, w: int, h: int, mood: str, sign: bool = True) -> None:
    """Flat-roofed cold store: dark mass, lit roof edge, roof chillers, dock doors, warm/cool windows."""
    wall, edge = ("deep", "teal") if mood == "calm" else ("wine", "ember")
    c.img[gy - h:gy, x:x + w] = PAL[wall]
    c.img[gy - h, x:x + w] = PAL[edge]
    c.img[gy - h:gy, x] = PAL[edge]
    for k in range(x + 3, x + w - 6, 9):                           # roof chiller units
        c.img[gy - h - 3:gy - h, k:k + 5] = PAL["abyss"]
        c.img[gy - h - 3, k:k + 5] = PAL[edge]
    for k in range(x + 4, x + w - 5, 8):                           # dock doors
        c.img[gy - 6:gy, k:k + 5] = PAL["abyss"]
        c.img[gy - 6, k:k + 5] = PAL["mist" if mood == "calm" else "coral"]
    lit = "cream" if mood == "calm" else "coral"
    rng = np.random.default_rng(x)
    for yy in range(gy - h + 4, gy - 9, 4):                        # window strip, some lit
        for xx in range(x + 3, x + w - 3, 4):
            if rng.random() < 0.55:
                c.img[yy:yy + 2, xx:xx + 2] = PAL[lit]
    if sign:                                                       # cold-chain snowflake sign
        sx, sy = x + w // 2, gy - h + 5
        for dx, dy in [(0, 0), (-2, 0), (2, 0), (0, -2), (0, 2), (-1, -1), (1, 1), (-1, 1), (1, -1)]:
            if 0 <= sy + dy < c.h and 0 <= sx + dx < c.w:
                c.img[sy + dy, sx + dx] = PAL["aqua" if mood == "calm" else "cream"]


def reefer(c: Canvas, x: int, gy: int, mood: str) -> None:
    """Refrigerated truck in silhouette: box trailer + reefer unit + cab + wheels + headlight beam."""
    body, trim = ("abyss", "teal") if mood == "calm" else ("abyss", "ember")
    c.img[gy - 12:gy - 3, x:x + 30] = PAL["cream" if mood == "calm" else "mist"]       # trailer box
    c.img[gy - 12, x:x + 30] = PAL[trim]
    c.img[gy - 10:gy - 5, x + 3:x + 27] = PAL["mist" if mood == "calm" else "cream"]
    for k in range(x + 5, x + 26, 6):                                                   # ribbing (dither stripes)
        c.img[gy - 11:gy - 4, k] = PAL["aqua" if mood == "calm" else "coral"]
    c.img[gy - 11:gy - 6, x + 30:x + 33] = PAL[body]                                    # reefer unit
    c.img[gy - 9:gy - 3, x + 33:x + 42] = PAL[body]                                     # cab
    c.img[gy - 8:gy - 6, x + 37:x + 41] = PAL["aqua" if mood == "calm" else "coral"]    # windscreen
    for wx in (x + 4, x + 10, x + 24, x + 37):
        c.img[gy - 3:gy, wx:wx + 4] = PAL["abyss"]
        c.img[gy - 2, wx + 1:wx + 3] = PAL[trim]
    beam = (c.yy >= gy - 7) & (c.yy <= gy - 3) & (c.xx > x + 42) & (c.xx < x + 42 + 28) & \
           (np.abs(c.yy - (gy - 5)) <= (c.xx - x - 42) * 0.12 + 1)
    c.stipple("cream", beam, 0.45)


def reeds(c: Canvas, base: int, color: str, seed: int) -> None:
    rng = np.random.default_rng(seed)
    n = c.noise1d(c.w, 4, seed)
    top = base - 3 - n * 6
    c.solid(color, c.yy >= top[None, :])
    for x in rng.integers(0, c.w, c.w // 2):
        h = int(rng.integers(5, int(c.h * 0.22)))
        lean = rng.choice([-1, 0, 1])
        for k in range(h):
            yy, xx = int(top[x]) - k, x + (lean * k) // 5
            if 0 <= yy < c.h and 0 <= xx < c.w:
                c.img[yy, xx] = PAL[color]
        if rng.random() < 0.3:                                       # cattail head
            yy, xx = int(top[x]) - h, x + (lean * h) // 5
            c.img[max(0, yy - 2):yy + 1, max(0, xx):min(c.w, xx + 2)] = PAL[color]


def precipitation(c: Canvas, mood: str) -> None:
    if mood == "calm":                                               # falling snow: sparse cream flecks
        m = c.rng.random((c.h, c.w)) < 0.004
        c.solid("mist", m)
    elif mood == "alert":                                            # rain: short diagonal streaks
        for _ in range(c.w * c.h // 90):
            x, y = int(c.rng.integers(0, c.w)), int(c.rng.integers(0, c.h - 4))
            for k in range(3):
                if x + k < c.w:
                    c.img[y + k, x + k // 2] = PAL["mist"]


def grain(c: Canvas, amount: float = 0.025) -> None:
    """Print-like halftone grain: swap a few pixels to the neighbouring palette tone."""
    flat = c.img.reshape(-1, 3)
    m = c.rng.random(len(flat)) < amount
    keys = list(PAL)
    arr = np.array([PAL[k] for k in keys])
    for i in np.nonzero(m)[0]:
        d = ((arr - flat[i]) ** 2).sum(1)
        order = np.argsort(d)
        flat[i] = arr[order[1 if c.rng.random() < 0.5 else 0]]


# ------------------------------------------------------------------ compositions
def scene(w: int, h: int, mood: str, seed: int = 3, focus: str = "warehouse") -> Canvas:
    c = Canvas(w, h, seed)
    horizon = int(h * 0.64)
    sky(c, mood, horizon)
    moon_x = w * (0.2 if mood == "calm" else 0.3)
    disc(c, moon_x, h * (0.2 if mood == "calm" else 0.34), h * 0.075, mood)
    clouds(c, int(h * 0.1), int(h * 0.3), mood, seed, n=4 if mood != "alert" else 6)
    ridge(c, h * 0.62, h * 0.1, seed + 1, "cool" if mood == "calm" else "warm", 0.45 if mood == "calm" else 0.6,
          0.3 if mood == "calm" else 0.35)
    peak(c, w * 0.46, h * 0.64, h * 0.42, w * 0.2, mood, seed + 2)
    peak(c, w * 0.72, h * 0.64, h * 0.25, w * 0.14, mood, seed + 4)
    shore_y = int(h * 0.66)
    tl = ridge(c, shore_y, h * 0.03, seed + 6, "cool" if mood == "calm" else "storm_sky", 0.18, 0.1)
    pines(c, tl, w // 7, 7, 17, "abyss" if mood == "alert" else ("deep" if mood == "calm" else "wine"), seed + 3)
    ground = int(h * 0.84)
    lake(c, shore_y + 1, ground, int(w * 0.5), mood, moon_x)
    land = (c.yy >= shore_y + 1) & (c.yy < ground) & (c.xx >= int(w * 0.5) + (c.yy - shore_y) * 0.6)
    c.ramp_fill(np.full((h, w), 0.12), "cool" if mood == "calm" else "storm_sky", mask=land)
    c.solid("abyss", c.yy >= ground)
    c.img[ground, :] = PAL["teal" if mood == "calm" else "ember"]
    if focus == "warehouse":
        warehouse(c, int(w * 0.58), ground, int(w * 0.17), int(h * 0.19), mood)
        warehouse(c, int(w * 0.78), ground, int(w * 0.11), int(h * 0.13), mood, sign=False)
        reefer(c, int(w * 0.42), ground, mood)
    elif focus == "pipeline":       # data towers for the data-engineering dashboard
        for i, x in enumerate(range(int(w * 0.55), int(w * 0.95), int(w * 0.07))):
            th = int(h * (0.15 + 0.06 * ((i * 37) % 4)))
            warehouse(c, x, ground, int(w * 0.05), th, mood, sign=False)
        reefer(c, int(w * 0.4), ground, mood)
    precipitation(c, mood)
    reeds(c, h, "abyss", seed + 9)
    grain(c, 0.015)
    return c


def tile(mood: str = "calm") -> Canvas:
    """8x8 dithered texture for panel backgrounds (very subtle: two adjacent dark tones)."""
    c = Canvas(8, 8, 1)
    a, b = ("abyss", "deep") if mood == "calm" else ("abyss", "wine")
    c.solid(a, np.ones((8, 8), bool))
    c.solid(b, c.bayer < 0.12)
    return c


def main() -> None:
    for mood in ("calm", "watch", "alert"):
        scene(400, 120, mood).save(OUT / f"banner_{mood}.png", 4)          # 1600 x 480 dashboard hero
        scene(320, 180, mood, seed=5).save(OUT / f"hero_{mood}.png", 6)     # 1920 x 1080 report / video title
    scene(400, 120, "calm", seed=11, focus="pipeline").save(OUT / "banner_de.png", 4)
    scene(400, 120, "watch", seed=11, focus="pipeline").save(OUT / "banner_de_watch.png", 4)
    for mood in ("calm", "watch"):
        tile(mood).save(OUT / f"tile_{mood}.png", 2)
    print("pixel art ->", OUT)


if __name__ == "__main__":
    main()
