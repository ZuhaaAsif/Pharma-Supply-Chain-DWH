"""
Renders deliverables/01_Phase1_SDI_Sales_Demand/Milestone2_BI/Milestone.2.SDI.BI.Video.mp4 (1920x1080, 30 fps, <= 5 min) on Windows:
  * narration   : YOUR recordings from recordings/m2/ (1.m4a ... 14.m4a, one per section of docs/video_scripts/VIDEO_SCRIPT_M2.md);
                  any section without a recording falls back to Windows SAPI text-to-speech (voice Zira)
  * picture     : title bar + REAL screenshot captured from the running stack (scripts/dashboards/capture_screens.py);
                  tall dashboards scroll slowly from top to bottom while the scene plays
  * captions    : narration burnt in, sentence by sentence, timed by character count
  * assembly    : ffmpeg (imageio-ffmpeg binary), one clip per scene, then concatenated

    python scripts/video/build_video_m2.py            (scene text lives in scripts/video/narration_m2.py)
    python scripts/video/build_video_m2.py --tts      (ignore recordings, computer voice only)
    python scripts/video/build_video_m2.py --phase2   (Phase 2 video: narration_p2.py, recordings/p2/, Milestone.3.IER.Video.mp4)
    python scripts/video/build_video_m2.py --phase3   (Phase 3 video: narration_p3.py, recordings/p3/, Milestone.4.TRC.Video.mp4;
                                                       on Linux/macOS the fallback voice is espeak-ng)
    python scripts/video/build_video_m2.py --phase4   (Phase 4 video: narration_p4.py, recordings/p4/, Milestone.5.CON.Video.mp4;
                                                       coral / deep-teal title bar to match the pixel-art dashboards)
"""
from __future__ import annotations

import os
import re
import subprocess
import sys
import textwrap
import wave
from pathlib import Path

import imageio_ffmpeg
from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts" / "video"))
PHASE2 = "--phase2" in sys.argv or os.getenv("SDI_VIDEO_PHASE") == "2"
PHASE3 = "--phase3" in sys.argv or os.getenv("SDI_VIDEO_PHASE") == "3"
PHASE4 = "--phase4" in sys.argv or os.getenv("SDI_VIDEO_PHASE") == "4"
if PHASE4:   # Phase 4 (CON enterprise fact constellation, bonus)
    from narration_p4 import SCENES  # noqa: E402
    OUT = ROOT / "deliverables" / "04_Phase4_CON_Enterprise_Constellation" / "Milestone.5.CON.Video.mp4"
    SCRIPT_MD, SCRIPT_TITLE = ROOT / "docs" / "video_scripts" / "VIDEO_SCRIPT_P4.md", "Milestone.5.CON.Video"
    WORK = Path(os.getenv("SDI_VIDEO_WORK", "D:/tmp/con_video_p4" if os.name == "nt" else "/tmp/con_video_p4"))
    VO_DIR = Path(os.getenv("SDI_VO_DIR", ROOT / "recordings" / "p4"))
elif PHASE3:   # Phase 3 (TRC traceability & cold-chain mart)
    from narration_p3 import SCENES  # noqa: E402
    OUT = ROOT / "deliverables" / "03_Phase3_TRC_Traceability_ColdChain" / "Milestone.4.TRC.Video.mp4"
    SCRIPT_MD, SCRIPT_TITLE = ROOT / "docs" / "video_scripts" / "VIDEO_SCRIPT_P3.md", "Milestone.4.TRC.Video"
    WORK = Path(os.getenv("SDI_VIDEO_WORK", "D:/tmp/trc_video_p3" if os.name == "nt" else "/tmp/trc_video_p3"))
    VO_DIR = Path(os.getenv("SDI_VO_DIR", ROOT / "recordings" / "p3"))
elif PHASE2:   # Phase 2 (IER inventory mart): same renderer, its own narration, output, script and recordings folder
    from narration_p2 import SCENES  # noqa: E402
    OUT = ROOT / "deliverables" / "02_Phase2_IER_Inventory_Expiry_Replenishment" / "Milestone.3.IER.Video.mp4"
    SCRIPT_MD, SCRIPT_TITLE = ROOT / "docs" / "video_scripts" / "VIDEO_SCRIPT_P2.md", "Milestone.3.IER.Video"
    WORK = Path(os.getenv("SDI_VIDEO_WORK", "D:/tmp/ier_video_p2"))
    VO_DIR = Path(os.getenv("SDI_VO_DIR", ROOT / "recordings" / "p2"))
else:
    from narration_m2 import SCENES  # noqa: E402
    OUT = ROOT / "deliverables" / "01_Phase1_SDI_Sales_Demand/Milestone2_BI" / "Milestone.2.SDI.BI.Video.mp4"
    SCRIPT_MD, SCRIPT_TITLE = ROOT / "docs" / "video_scripts" / "VIDEO_SCRIPT_M2.md", "Milestone.2.SDI.BI.Video"
    WORK = Path(os.getenv("SDI_VIDEO_WORK", "D:/tmp/sdi_video_m2"))
    VO_DIR = Path(os.getenv("SDI_VO_DIR", ROOT / "recordings" / "m2"))
AUDIO_EXT = {".wav", ".mp3", ".m4a", ".aac", ".ogg", ".opus", ".flac", ".wma", ".webm", ".mp4", ".mov", ".3gp", ".amr"}
USE_TTS_ONLY = "--tts" in sys.argv
FFMPEG = imageio_ffmpeg.get_ffmpeg_exe()
W, H, FPS = 1920, 1080, 30
TOP, CAP = 96, 150                        # title bar / caption band heights
VIEW_W, VIEW_H = 1800, H - TOP - CAP - 24  # screenshot viewport
NAVY, INK, SURF = (31, 58, 95), (20, 20, 20), (250, 250, 248)
if PHASE4:   # Living Coral / Aqua Splash palette (deep teal shade for the bar, cream surface)
    NAVY, SURF = (18, 58, 68), (247, 235, 221)
FONT = "C:/Windows/Fonts/segoeui.ttf" if os.name == "nt" else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"
FONTB = "C:/Windows/Fonts/segoeuib.ttf" if os.name == "nt" else "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"
f = lambda s, b=False: ImageFont.truetype(FONTB if b else FONT, s)


def tts(text: str, wav: Path) -> float:
    if os.name != "nt":   # Linux / macOS fallback: espeak-ng (draft voice; replace with recordings/<phase>/N.m4a)
        subprocess.run(["espeak-ng", "-v", "en-us+f3", "-s", "158", "-w", str(wav), text], check=True)
        with wave.open(str(wav)) as w:
            return w.getnframes() / w.getframerate()
    ps = (
        "Add-Type -AssemblyName System.Speech; $s = New-Object System.Speech.Synthesis.SpeechSynthesizer; "
        "try { $s.SelectVoice('Microsoft Zira Desktop') } catch {}; $s.Rate = 0; "
        f"$s.SetOutputToWaveFile('{wav}'); $s.Speak([IO.File]::ReadAllText('{wav.with_suffix('.txt')}')); $s.Dispose()"
    )
    wav.with_suffix(".txt").write_text(text, encoding="utf-8")
    subprocess.run(["powershell", "-NoProfile", "-Command", ps], check=True)
    with wave.open(str(wav)) as w:
        return w.getnframes() / w.getframerate()


def recording(n: int) -> Path | None:
    """Section n's recording: 1.m4a, 01.wav, 'section 1.mp3', ... (first digits in the file name = section number)."""
    if USE_TTS_ONLY or not VO_DIR.is_dir():
        return None
    hits = [p for p in sorted(VO_DIR.iterdir()) if p.suffix.lower() in AUDIO_EXT
            and (m := re.search(r"\d+", p.stem)) and int(m.group()) == n]
    return hits[0] if hits else None


def own_voice(src: Path, wav: Path) -> float:
    """Recording -> 48 kHz WAV: trim leading/trailing silence, even out loudness across sections, 0.3 s lead-in."""
    af = ("silenceremove=start_periods=1:start_threshold=-45dB:start_silence=0.1,areverse,"
          "silenceremove=start_periods=1:start_threshold=-45dB:start_silence=0.15,areverse,"
          "loudnorm=I=-16:TP=-1.5:LRA=11,adelay=300:all=1")
    subprocess.run([FFMPEG, "-y", "-loglevel", "error", "-i", str(src), "-vn", "-af", af, "-ar", "48000", "-ac", "2",
                    "-c:a", "pcm_s16le", str(wav)], check=True)
    with wave.open(str(wav)) as w:
        return w.getnframes() / w.getframerate()


def trim_bottom(im: Image.Image, pad: int = 24) -> Image.Image:
    """Full-page dashboard screenshots end in a large empty area: cut it so the scroll never shows blank space."""
    import numpy as np
    g = np.asarray(im.convert("L"), dtype=np.int16)
    busy = np.where(g.std(axis=1) > 6)[0]
    return im if not len(busy) else im.crop((0, 0, im.width, min(im.height, int(busy[-1]) + pad)))


def background(title: str, step: str, path: Path) -> None:
    im = Image.new("RGB", (W, H), SURF)
    d = ImageDraw.Draw(im)
    d.rectangle([0, 0, W, TOP], fill=NAVY)
    d.text((48, TOP // 2), title, font=f(40, True), fill="white", anchor="lm")
    d.text((W - 48, TOP // 2), step, font=f(26), fill=(200, 210, 225), anchor="rm")
    d.rectangle([0, H - CAP, W, H], fill=(236, 235, 230))
    im.save(path)


def text_slide(lines: list[str], path: Path) -> None:
    """Full-viewport text card (title / problems / summary scenes)."""
    im = Image.new("RGB", (VIEW_W, VIEW_H), "white")
    d = ImageDraw.Draw(im)
    y = 40
    for ln in lines:
        bold = ln.startswith("# ")
        size = 52 if bold else 34
        txt = ln[2:] if bold else ln
        for part in textwrap.wrap(txt, 70 if not bold else 50) or [""]:
            d.text((60, y), part, font=f(size, bold), fill=NAVY if bold else INK)
            y += int(size * 1.45)
        y += 10
    im.save(path)


def captions(text: str, dur: float, stem: Path) -> list[tuple[Path, float, float]]:
    sents = [s.strip() for s in re.split(r"(?<=[.!?])\s+", text) if s.strip()]
    total = sum(len(s) for s in sents)
    out, t = [], 0.4
    for i, s in enumerate(sents):
        span = (dur - 0.4) * len(s) / total
        im = Image.new("RGBA", (W, CAP), (0, 0, 0, 0))
        d = ImageDraw.Draw(im)
        lines = textwrap.wrap(s, 105)[:3]
        y0 = CAP // 2 - len(lines) * 21
        for k, ln in enumerate(lines):
            d.text((W // 2, y0 + k * 42 + 20), ln, font=f(32), fill=INK, anchor="mm")
        p = stem.with_name(f"{stem.name}_cap{i}.png")
        im.save(p)
        out.append((p, t, t + span))
        t += span
    return out


def clip(i: int, scene: dict) -> Path:
    key = f"{i:02d}_{scene['key']}"
    wav = WORK / f"{key}.wav"
    rec = recording(i + 1)
    dur = (own_voice(rec, wav) if rec else tts(scene["say"], wav)) + 1.0
    bg, shot = WORK / f"{key}_bg.png", WORK / f"{key}_shot.png"
    background(scene["title"], scene.get("step", ""), bg)
    if scene.get("image"):
        img = ROOT / scene["image"]
        if not img.exists() and scene.get("fallback"):   # Phase 3: preview render until the real screenshot exists
            img = ROOT / scene["fallback"]
        src = trim_bottom(Image.open(img).convert("RGB"))
        if scene.get("crop"):
            src = src.crop(scene["crop"])
        src = src.resize((VIEW_W, max(1, round(src.height * VIEW_W / src.width))))
        if src.height < VIEW_H:
            pad = Image.new("RGB", (VIEW_W, VIEW_H), "white")
            pad.paste(src, (0, (VIEW_H - src.height) // 2))
            src = pad
        src.save(shot)
    else:
        text_slide(scene["card"], shot)
    caps = captions(scene["say"], dur, WORK / key)
    scroll_h = Image.open(shot).height - VIEW_H
    y = "0" if scroll_h <= 0 else f"min({scroll_h}\\,max(0\\,(t-1.5)/{max(dur - 3.5, 1):.2f}*{scroll_h}))"
    inputs = ["-loop", "1", "-framerate", str(FPS), "-i", str(bg), "-loop", "1", "-framerate", str(FPS), "-i", str(shot)]
    for p, _, _ in caps:
        inputs += ["-loop", "1", "-framerate", str(FPS), "-i", str(p)]
    inputs += ["-i", str(wav)]
    fc = f"[1:v]crop={VIEW_W}:{VIEW_H}:0:'{y}'[s];[0:v][s]overlay={(W - VIEW_W) // 2}:{TOP + 12}[v0]"
    for k, (_, a, b) in enumerate(caps):
        fc += f";[v{k}][{k + 2}:v]overlay=0:{H - CAP}:enable='between(t,{a:.2f},{b:.2f})'[v{k + 1}]"
    out = WORK / f"{key}.mp4"
    subprocess.run([FFMPEG, "-y", "-loglevel", "error", *inputs, "-filter_complex", fc, "-map", f"[v{len(caps)}]",
                    "-map", f"{len(caps) + 2}:a", "-t", f"{dur:.2f}", "-r", str(FPS), "-c:v", "libx264", "-pix_fmt",
                    "yuv420p", "-preset", "medium", "-crf", "20", "-c:a", "aac", "-b:a", "160k", "-ar", "48000", str(out)],
                   check=True)
    print(f"  {key}: {dur:5.1f}s   {'voice: ' + rec.name if rec else 'voice: TTS'}")
    return out


def main() -> None:
    WORK.mkdir(parents=True, exist_ok=True)
    parts = [clip(i, s) for i, s in enumerate(SCENES)]
    lst = WORK / "concat.txt"
    lst.write_text("".join(f"file '{p.as_posix()}'\n" for p in parts))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run([FFMPEG, "-y", "-loglevel", "error", "-f", "concat", "-safe", "0", "-i", str(lst), "-c", "copy",
                    "-movflags", "+faststart", str(OUT)], check=True)
    def seconds(p: Path) -> float:
        h, m, s = re.search(r"Duration: (\d+):(\d+):([\d.]+)", subprocess.run(
            [FFMPEG, "-i", str(p)], capture_output=True, text=True).stderr).groups()
        return int(h) * 3600 + int(m) * 60 + float(s)
    total = sum(seconds(p) for p in parts)
    print(f"wrote {OUT.relative_to(ROOT)}  ({int(total // 60)}:{total % 60:04.1f})")
    if total > 300:
        print("WARNING: longer than the 5-minute limit - re-record the longest sections a little faster")
    SCRIPT_MD.write_text(
        f"# {SCRIPT_TITLE} — narration script\n\n" +
        "\n".join(f"## {i + 1}. {s['title']}\n\n{s['say']}\n" for i, s in enumerate(SCENES)), encoding="utf-8")


if __name__ == "__main__":
    main()
