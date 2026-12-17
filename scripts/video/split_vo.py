"""
Split ONE continuous voice-over recording into the per-section files replace_vo.py expects (1.wav ... N.wav).

The cuts go into the N-1 LONGEST pauses of the recording - so leave a clear pause (about a second) between sections
when you record. It prints each piece's length next to the section title and the first words you should hear, so
you can check the cuts before rendering. If a cut is wrong, give the cut times yourself with --cuts.

    python scripts/video/split_vo.py --phase3 D:/path/my_voiceover.m4a          # auto: cut at the 13 longest pauses
    python scripts/video/split_vo.py --phase3 my_vo.m4a --cuts 0:21,0:43,1:05,...  # manual: 13 times (m:ss or seconds)
    python scripts/video/replace_vo.py --phase3                                  # then build the video

Options: --phase2 / --phase3 (default: Milestone 2), --min-pause 0.5 (seconds), --noise -35 (dB threshold).
Output folder: recordings/m2 | p2 | p3 (existing 1..N files there are replaced).
"""
from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

import imageio_ffmpeg

ROOT = Path(__file__).resolve().parents[2]
FFMPEG = imageio_ffmpeg.get_ffmpeg_exe()


def seconds(t: str) -> float:
    parts = [float(x) for x in t.strip().split(":")]
    return sum(v * 60 ** i for i, v in enumerate(reversed(parts)))


def duration(path: Path) -> float:
    err = subprocess.run([FFMPEG, "-i", str(path)], capture_output=True, text=True).stderr
    h, m, s = re.search(r"Duration: (\d+):(\d+):([\d.]+)", err).groups()
    return int(h) * 3600 + int(m) * 60 + float(s)


def pauses(path: Path, noise: float, min_pause: float) -> list[tuple[float, float]]:
    err = subprocess.run([FFMPEG, "-i", str(path), "-af", f"silencedetect=noise={noise}dB:d={min_pause}", "-f", "null", "-"],
                         capture_output=True, text=True).stderr
    starts = [float(x) for x in re.findall(r"silence_start: ([\d.]+)", err)]
    ends = [float(x) for x in re.findall(r"silence_end: ([\d.]+)", err)]
    return list(zip(starts, ends))


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("audio")
    ap.add_argument("--phase2", action="store_true")
    ap.add_argument("--phase3", action="store_true")
    ap.add_argument("--cuts", help="comma-separated cut times (N-1 of them), m:ss or seconds")
    ap.add_argument("--min-pause", type=float, default=0.5)
    ap.add_argument("--noise", type=float, default=-35.0)
    a = ap.parse_args()

    phase = "3" if a.phase3 else "2" if a.phase2 else None
    if phase:
        os.environ["SDI_VIDEO_PHASE"] = phase
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    mod = {"2": "narration_p2", "3": "narration_p3"}.get(phase, "narration_m2")
    scenes = __import__(mod).SCENES
    n = len(scenes)
    src = Path(a.audio).resolve()
    total = duration(src)

    if a.cuts:
        cuts = sorted(seconds(t) for t in a.cuts.split(","))
        if len(cuts) != n - 1:
            raise SystemExit(f"--cuts needs {n - 1} times for {n} sections, got {len(cuts)}")
    else:
        ps = [p for p in pauses(src, a.noise, a.min_pause) if 1.0 < p[0] and p[1] < total - 1.0]
        if len(ps) < n - 1:
            raise SystemExit(f"found only {len(ps)} pauses >= {a.min_pause}s, need {n - 1}. Try --min-pause 0.3 or "
                             f"--noise -30, or give the cut times with --cuts.")
        longest = sorted(ps, key=lambda p: p[1] - p[0], reverse=True)[: n - 1]
        cuts = sorted((s + e) / 2 for s, e in longest)

    out = ROOT / "recordings" / {"2": "p2", "3": "p3"}.get(phase, "m2")
    out.mkdir(parents=True, exist_ok=True)
    for old in out.iterdir():
        if old.is_file() and re.match(r"^\D*(\d+)", old.stem) and 1 <= int(re.match(r"^\D*(\d+)", old.stem).group(1)) <= n:
            old.unlink()
    bounds = [0.0] + cuts + [total]
    print(f"{src.name}: {total:.1f}s -> {n} sections in {out}")
    for i in range(n):
        t0, t1 = bounds[i], bounds[i + 1]
        dst = out / f"{i + 1}.wav"
        subprocess.run([FFMPEG, "-y", "-loglevel", "error", "-ss", f"{t0:.3f}", "-to", f"{t1:.3f}", "-i", str(src),
                        "-vn", "-ac", "1", "-ar", "48000", str(dst)], check=True)
        words = " ".join(scenes[i]["say"].split()[:6])
        m, s = divmod(t0, 60)
        print(f"  {i + 1:2d}. {int(m)}:{s:04.1f}  {t1 - t0:5.1f}s  {scenes[i]['title'][:44]:44s} should start: \"{words} ...\"")
    print("\nListen to the start of a few pieces; if one is off, re-run with --cuts (the m:ss column shows the current cuts).")
    print(f"Then: python scripts/video/replace_vo.py {'--phase' + phase if phase else ''}".rstrip())


if __name__ == "__main__":
    main()
