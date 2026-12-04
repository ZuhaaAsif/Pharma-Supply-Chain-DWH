"""
Replace the computer voice in the Milestone 2 video with your own recordings, one file per section.

  1. Record each section of docs/VIDEO_SCRIPT_M2.md separately and name the files by section number:
         1.m4a  2.m4a  3.m4a  ...  14.m4a
     (any audio format: wav, mp3, m4a, ogg, opus, flac, webm ... ; "01.wav" or "section 1.mp3" also work)
  2. Put them in  recordings/m2/   (or pass another folder as the argument)
  3. Run:
         python scripts/video/replace_vo.py                 # uses recordings/m2/
         python scripts/video/replace_vo.py D:/my/vo_folder # or any folder
         python scripts/video/replace_vo.py --phase2        # Phase 2 video: recordings/p2/, docs/VIDEO_SCRIPT_P2.md

What happens
  * each scene is rebuilt around YOUR recording: the scene lasts as long as you speak, so the screenshot scroll and
    the burnt-in captions stay in sync with your voice
  * leading/trailing silence is trimmed and loudness is evened out, so sections recorded on different days match
  * a section with no recording yet keeps the computer voice (handy for doing it a few sections at a time)
  * re-record one section? just replace that file and run again
  * output: deliverables/Milestone.2.SDI.BI.Video.mp4 (warns if over 5 minutes)
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BUILD = ROOT / "scripts" / "video" / "build_video_m2.py"


def main() -> None:
    if len([a for a in sys.argv[1:] if a != "--phase2"]) > 1 or "-h" in sys.argv or "--help" in sys.argv:
        raise SystemExit(__doc__)
    phase2 = "--phase2" in sys.argv
    if phase2:
        sys.argv.remove("--phase2")
        os.environ["SDI_VIDEO_PHASE"] = "2"
    folder = Path(sys.argv[1]).resolve() if len(sys.argv) == 2 else ROOT / "recordings" / ("p2" if phase2 else "m2")
    if not folder.is_dir():
        folder.mkdir(parents=True, exist_ok=True)
        raise SystemExit(f"Created {folder}\nPut your recordings 1 ... 14 there and run this again.")

    os.environ["SDI_VO_DIR"] = str(folder)
    sys.path.insert(0, str(BUILD.parent))
    import build_video_m2 as b  # noqa: E402  (reads SDI_VO_DIR at import)
    SCENES = b.SCENES

    found = {n: b.recording(n) for n in range(1, len(SCENES) + 1)}
    print(f"recordings folder: {folder}")
    for n, p in found.items():
        print(f"  {n:2d}. {SCENES[n - 1]['title'][:60]:60s}  {p.name if p else '-- missing, computer voice'}")
    stray = [p.name for p in folder.iterdir() if p.is_file() and p not in found.values()]
    if stray:
        print(f"  ignored (not 1-{len(SCENES)} or not audio): {', '.join(stray)}")
    if not any(found.values()):
        raise SystemExit("No recordings found - nothing to replace.")
    print("rendering ...")
    subprocess.run([sys.executable, str(BUILD)], check=True, env=os.environ)


if __name__ == "__main__":
    main()
