"""
Repairs an Excel-damaged copy of data/raw/06_hospital_demand_data.csv (idempotent).

Problem: opening the instructor CSV in Excel and saving it again silently rewrites it:
  * DemandMonth          2023-01-01      -> 01/01/2023        (locale date format; validation rule R5 rejects it)
  * HospitalGLN          0950600400017   -> 9.506E+11         (13-digit key -> scientific notation, digits LOST)
  * GTIN14               09506000000015  -> 9.506E+12         (14-digit key -> scientific notation, digits LOST)
  * line endings LF -> CRLF
The file size check proves nothing else changed: 27,216 rows x (-4 GLN -5 GTIN +1 CRLF) = -217,728 bytes,
exactly the difference between the original (8,707,007 B) and the damaged copy (8,489,280 B).

Repair (deterministic, no guessing):
  * GTIN14       <- 01_master_data.csv by MedicineID (the conformed product master)
  * HospitalGLN  <- the committed generated refreshes (data/oversampled/*/06_...), which carried the original
                    hospital attributes over unchanged, by HospitalID
  * DemandMonth  <- parsed as DD/MM/YYYY (day is always 01 -> unambiguous) and written ISO
    python scripts/data/repair_raw_hospital_demand.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from pipeline import config  # noqa: E402

F = config.RAW_DIR / "06_hospital_demand_data.csv"


def main() -> None:
    df = pd.read_csv(F, dtype=str, keep_default_na=False)
    damaged = df.DemandMonth.str.contains("/").any() or df.HospitalGLN.str.contains("E+", regex=False).any()
    if not damaged:
        print("06_hospital_demand_data.csv already clean - nothing to do")
        return
    master = pd.read_csv(config.RAW_DIR / "01_master_data.csv", dtype=str).drop_duplicates("MedicineID")
    gtin = dict(zip(master.MedicineID, master.GTIN14))
    gen = pd.concat([pd.read_csv(p, dtype=str) for p in sorted(config.OVERSAMPLED_DIR.glob("*/06_hospital_demand_data.csv"))])
    gen = gen[gen.HospitalGLN.str.fullmatch(r"\d{13}", na=False)]
    gln = gen.groupby("HospitalID").HospitalGLN.agg(lambda s: s.mode().iloc[0]).to_dict()

    missing = set(df.HospitalID) - set(gln) | set(df.MedicineID) - set(gtin)
    if missing:
        raise SystemExit(f"cannot repair, no reference value for: {sorted(missing)}")
    d = pd.to_datetime(df.DemandMonth, format="%d/%m/%Y", errors="coerce")
    if d.isna().any() or (d.dt.day != 1).any():
        raise SystemExit("unexpected DemandMonth values - refusing to guess")
    df["DemandMonth"] = d.dt.strftime("%Y-%m-%d")
    df["HospitalGLN"] = df.HospitalID.map(gln)
    df["GTIN14"] = df.MedicineID.map(gtin)
    F.with_suffix(".excel_damaged.bak").write_bytes(F.read_bytes())
    df.to_csv(F, index=False, lineterminator="\n")
    print(f"repaired {len(df)} rows -> {F} ({F.stat().st_size:,} bytes; original instructor file was 8,707,007)")


if __name__ == "__main__":
    main()
