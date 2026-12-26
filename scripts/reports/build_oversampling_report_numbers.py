"""
Generates docs/report_latex_oversampling/tables.tex + numbers.tex for the Oversampling (data generation) report from
data/oversampled/refresh_*/generation_stats.json (written by pipeline/oversampling/generator.py on every refresh).
Build:  python scripts/reports/build_oversampling_report_numbers.py && cd docs/report_latex_oversampling && pdflatex main.tex (x2)
"""
from __future__ import annotations

import json
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT_DIR = ROOT / "docs" / "report_latex_oversampling"

# Base row counts of the 7 instructor files (project specification table; 2023-2025 history, 2026 Q1-Q2 partial)
BASE = {"master": 63, "manufacturing": 561, "delivery": 999, "warehouse": 112_184, "sales": 500_000,
        "hospital_demand": 27_216, "iot": 293_425}
LABEL = {"master": "01 master", "manufacturing": "02 manufacturing", "delivery": "03 delivery",
         "warehouse": "04 warehouse", "sales": "05 sales", "hospital_demand": "06 hospital", "iot": "07 IoT (stream)"}
MART = {1: "SDI", 2: "SDI", 3: "IER", 4: "IER", 5: "TRC", 6: "TRC"}
BAD_NAMES = {"null_sku": "null SKU", "bad_date": "impossible date", "duplicate_pk": "duplicate key",
             "bad_number": "negative / non-numeric value", "neg_price": "negative price", "neg_qty": "negative quantity",
             "null_key": "null key", "out_of_range": "out-of-range reading"}


def fmt(n: int) -> str:
    return f"{n:,}"


def main() -> None:
    stats = []
    for d in sorted((ROOT / "data" / "oversampled").glob("refresh_*")):
        f = d / "generation_stats.json"
        if f.exists():
            stats.append(json.loads(f.read_text(encoding="utf-8")))
    if not stats:
        raise SystemExit("no generation_stats.json found under data/oversampled/")
    n = len(stats)

    rows_by = {k: [0] * n for k in BASE}
    growth_by = {k: [None] * n for k in BASE}
    bad_total, bad_kinds = [0] * n, Counter()
    for i, s in enumerate(stats):
        for f in s["files"]:
            k = f["source_key"]
            rows_by[k][i] = f["rows_generated"]
            growth_by[k][i] = f["growth_factor"]
            bad_total[i] += f["malformed_injected"]
            bad_kinds.update(f.get("malformed_breakdown") or {})
    col_tot = [sum(rows_by[k][i] for k in BASE) for i in range(n)]
    base_tot, new_tot = sum(BASE.values()), sum(col_tot)

    # ---- rows table: file x refresh
    head = " & ".join(f"\\textbf{{R{i+1}}}\\newline{{\\scriptsize {s['refresh'][-6:]} {MART.get(i+1, '')}}}"
                      for i, s in enumerate(stats))
    lines = [r"\newcommand{\RowsTable}{%",
             r"\begin{tabularx}{\linewidth}{@{}l r " + "R" * n + r" r r@{}}",
             r"\toprule",
             rf"\textbf{{File}} & \textbf{{Base}} & {head} & \textbf{{New}} & \textbf{{+\%}}\\",
             r"\midrule"]
    for k in BASE:
        new = sum(rows_by[k])
        lines.append(f"{LABEL[k]} & {fmt(BASE[k])} & " + " & ".join(fmt(v) for v in rows_by[k])
                     + f" & {fmt(new)} & " + ("snapshot" if k == "master" else f"{100 * new / BASE[k]:.1f}") + "\\\\")
    lines += [r"\midrule",
              rf"\textbf{{Total}} & \textbf{{{fmt(base_tot)}}} & " + " & ".join(rf"\textbf{{{fmt(v)}}}" for v in col_tot)
              + rf" & \textbf{{{fmt(new_tot)}}} & \textbf{{{100 * new_tot / base_tot:.1f}}}\\",
              r"malformed injected & -- & " + " & ".join(fmt(v) for v in bad_total) + f" & {fmt(sum(bad_total))} & \\\\",
              r"\bottomrule", r"\end{tabularx}}"]

    # ---- growth-factor table
    g = [r"\newcommand{\GrowthTable}{%",
         r"\begin{tabularx}{\linewidth}{@{}l " + "R" * n + r"@{}}", r"\toprule",
         r"\textbf{Growth factor $g$} & " + " & ".join(f"\\textbf{{R{i+1}}}" for i in range(n)) + r"\\", r"\midrule"]
    for k in BASE:
        if k == "master":
            continue
        g.append(f"{LABEL[k]} & " + " & ".join("--" if v is None else f"{v:.3f}" for v in growth_by[k]) + r"\\")
    g += [r"\bottomrule", r"\end{tabularx}}"]

    # ---- refresh windows table
    w = [r"\newcommand{\WindowTable}{%",
         r"\begin{tabularx}{\linewidth}{@{}l l l l L@{}}", r"\toprule",
         r"\textbf{Refresh} & \textbf{Mart} & \textbf{New window} & \textbf{Template window} & \textbf{SKUs re-priced (SCD-2)}\\",
         r"\midrule"]
    for i, s in enumerate(stats):
        w.append(f"R{i+1} \\texttt{{{s['refresh'].replace('_', chr(92) + '_')}}} & {MART.get(i+1, '')} & "
                 f"{s['window'][0]} -- {s['window'][1]} & {s['template_window'][0]} -- {s['template_window'][1]} & "
                 f"{', '.join(s.get('price_changes') or [])}\\\\")
    w += [r"\bottomrule", r"\end{tabularx}}"]

    bad_desc = ", ".join(f"{BAD_NAMES.get(k, k.replace('_', ' '))} {v}" for k, v in bad_kinds.most_common())
    nums = {
        "NRefresh": str(n), "BaseRows": fmt(base_tot), "NewRows": fmt(new_tot),
        "NewPct": f"{100 * new_tot / base_tot:.1f}", "BadRows": fmt(sum(bad_total)),
        "BadPct": f"{100 * sum(bad_total) / new_tot:.2f}", "BadKinds": bad_desc,
        "AvgRefresh": fmt(round(new_tot / n)), "SalesPerQ": fmt(round(sum(rows_by['sales']) / n)),
        "IotPerQ": fmt(round(sum(rows_by['iot']) / n)), "WhPerQ": fmt(round(sum(rows_by['warehouse']) / n)),
    }
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / "tables.tex").write_text("\n".join(lines + [""] + g + [""] + w) + "\n", encoding="utf-8")
    (OUT_DIR / "numbers.tex").write_text(
        "".join(f"\\newcommand{{\\{k}}}{{{v}}}\n" for k, v in nums.items()), encoding="utf-8")
    print(f"{n} refreshes, {new_tot:,} new rows on {base_tot:,} base -> {OUT_DIR}")


if __name__ == "__main__":
    main()
