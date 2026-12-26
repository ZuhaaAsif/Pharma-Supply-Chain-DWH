"""
Runs the SQL of every Grafana panel against Postgres exactly as Grafana would (template variables = "All",
$__timeFilter = the dashboard's default range, $__timeGroupAlias -> date_trunc) and saves each result as CSV.

  * a smoke test for the dashboards (no Grafana needed): every panel query must execute without error
  * evidence: the numbers each panel showed after a pipeline stage (docs/evidence/p3/<stage>/panels/*.csv)

    python scripts/dashboards/run_panel_queries.py --dir grafana/trc_dashboards --stage base
    python scripts/dashboards/run_panel_queries.py --dir grafana/dashboards                 # check only
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import warnings
from pathlib import Path

import pandas as pd
import psycopg2

warnings.filterwarnings("ignore", message="pandas only supports SQLAlchemy")
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from pipeline import config  # noqa: E402


def _var_values(cur, v: dict) -> list[str]:
    if v.get("type") == "custom":
        return [o for o in v["query"].split(",")]
    cur.execute(v["query"])
    return [str(r[0]) for r in cur.fetchall() if r[0] is not None]


def render_sql(sql: str, values: dict[str, list[str]], t0: str, t1: str) -> str:
    for name, vals in values.items():
        quoted = ",".join("'" + x.replace("'", "''") + "'" for x in vals) or "''"
        sql = sql.replace(f"${{{name}:sqlstring}}", quoted).replace(f"${name}", quoted)
    sql = re.sub(r"\$__timeFilter\(([^)]+)\)", rf"\1 BETWEEN '{t0}' AND '{t1}'", sql)
    sql = re.sub(r"\$__timeGroupAlias\(([^,]+),\s*'1m'\)", r"date_trunc('minute', \1) AS time", sql)
    return sql


def run(dash_dir: Path, stage: str | None) -> list[dict]:
    out_dir = ROOT / "docs" / "evidence" / "p3" / stage / "panels" if stage else None
    if out_dir:
        out_dir.mkdir(parents=True, exist_ok=True)
    report = []
    with psycopg2.connect(config.PG_DSN, options="-c timezone=UTC") as c:
        c.autocommit = True
        cur = c.cursor()
        for f in sorted(dash_dir.glob("*.json")):
            d = json.loads(f.read_text())
            t0, t1 = d["time"]["from"], d["time"]["to"]
            if t0.startswith("now"):
                t0, t1 = "2020-01-01", "2030-12-31"
            values = {v["name"]: _var_values(cur, v) for v in d.get("templating", {}).get("list", [])}
            for p in d["panels"]:
                if p.get("type") == "row":
                    continue
                sql = render_sql(p["targets"][0]["rawSql"], values, t0, t1)
                try:
                    df = pd.read_sql(sql, c)
                    status, err = "OK", ""
                except Exception as e:  # noqa: BLE001
                    df, status, err = None, "ERROR", str(e).splitlines()[0]
                report.append({"dashboard": d["uid"], "panel_id": p["id"], "title": p["title"], "type": p["type"],
                               "rows": None if df is None else len(df), "status": status, "error": err})
                if out_dir is not None and df is not None:
                    df.to_csv(out_dir / f"{d['uid']}__{p['id']:02d}.csv", index=False)
    return report


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default="grafana/trc_dashboards")
    ap.add_argument("--stage", default=None)
    a = ap.parse_args()
    rep = run(ROOT / a.dir, a.stage)
    bad = [r for r in rep if r["status"] != "OK"]
    empty = [r for r in rep if r["status"] == "OK" and r["rows"] == 0]
    for r in bad:
        print(f"ERROR {r['dashboard']} #{r['panel_id']} {r['title']}: {r['error']}")
    for r in empty:
        print(f"empty {r['dashboard']} #{r['panel_id']} {r['title']}")
    print(f"{len(rep)} panels, {len(bad)} errors, {len(empty)} empty")
    if a.stage:
        pd.DataFrame(rep).to_csv(ROOT / "docs" / "evidence" / "p3" / a.stage / "panel_check.csv", index=False)
    sys.exit(1 if bad else 0)
