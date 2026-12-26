"""
Writes docs/report_latex_con/{numbers.tex,tables.tex} for Milestone.5.CON.Report from the live stack (bi_con.*, ops.*,
Airflow metadata), so every number in the report is the one the dashboards show.

    python scripts/reports/build_con_report_numbers.py
"""
from __future__ import annotations

import sys
from decimal import Decimal
from pathlib import Path

import psycopg2

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from pipeline import config  # noqa: E402

OUT = ROOT / "docs" / "report_latex_con"
PG = psycopg2.connect(config.PG_DSN, options="-c timezone=UTC")
AF = psycopg2.connect(config.PG_DSN.rsplit("/", 1)[0] + "/airflow", options="-c timezone=UTC")
ACTIONS = ["QA hold", "Expedite", "Transfer in", "Order now", "Markdown / transfer out", "Reduce", "OK"]


def rows(sql, con=PG):
    with con.cursor() as cur:
        cur.execute(sql)
        return [tuple(float(v) if isinstance(v, Decimal) else v for v in r) for r in cur.fetchall()]


def one(sql, con=PG):
    r = rows(sql, con)
    return r[0][0] if r else None


def tex(s) -> str:
    return str(s).replace("\\", "\\textbackslash{}").replace("&", "\\&").replace("%", "\\%").replace("_", "\\_") \
        .replace("#", "\\#").replace("$", "\\$")


def num(v, d=0) -> str:
    if v is None:
        return "--"
    return f"{v:,.{d}f}"


def usd(v) -> str:
    if v is None:
        return "--"
    return f"\\${v / 1e6:,.2f}M" if abs(v) >= 1e6 else f"\\${v / 1e3:,.0f}k" if abs(v) >= 1e3 else f"\\${v:,.0f}"


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    m: dict[str, str] = {}
    log = rows("SELECT plan_no, plan_label, plan_date, plan_rows, position_rows, publish_seconds FROM bi_con.refresh_log ORDER BY 1")
    names = {0: "Base", 1: "One", 2: "Two"}
    for no, label, d, prow, posr, pubs in log:
        k = names[no]
        m[f"PlanLabel{k}"], m[f"PlanDate{k}"] = tex(label), d.strftime("%d %b %Y")
        m[f"PlanRows{k}"], m[f"PosRows{k}"], m[f"PublishS{k}"] = num(prow), num(posr), num(pubs, 1)
    kh = {(no, k): v for no, k, v in rows("SELECT plan_no, kpi, value FROM bi_con.kpi_history")}
    for no in names:
        k = names[no]
        for kpi, macro, fmt in [("replenish_lines", "Replenish", num), ("expedite_lines", "Expedite", num),
                                ("transfer_lines", "TransferLines", num), ("transfer_packs", "TransferPacks", num),
                                ("order_value_usd", "OrderValue", usd), ("forecast_waste_value_usd", "Waste", usd),
                                ("qa_hold_packs", "QaHold", num), ("healthy_pct", "Healthy", lambda v: num(v, 1)),
                                ("median_days_of_cover", "MedianCover", lambda v: num(v, 1)),
                                ("month_inventory_turns_annualised", "Turns", lambda v: num(v, 2)),
                                ("month_stockout_rate_pct", "Stockout", lambda v: num(v, 1)),
                                ("month_hospital_fill_rate_pct", "FillRate", lambda v: num(v, 1))]:
            m[f"{macro}{k}"] = fmt(kh.get((no, kpi)))
    acts = rows("SELECT plan_no, action, count(*) FROM bi_con.replenishment_plan GROUP BY 1, 2")
    act = {(no, a): n for no, a, n in acts}
    p1 = rows("SELECT plan_no, 100.0 * count(*) FILTER (WHERE priority = 1) / count(*) FROM bi_con.replenishment_plan GROUP BY 1")
    for no, share in p1:
        m[f"PoneShare{names[no]}"] = num(share, 1)
        m[f"Mood{names[no]}"] = "alert" if share >= 25 else "watch" if share >= 10 else "calm"
    # enterprise KPIs
    k = rows("""SELECT min(month_start), max(month_start), count(*), avg(inventory_turns_annualised), avg(days_of_inventory),
                       avg(hospital_fill_rate_pct), avg(stockout_rate_pct), sum(waste_value_usd), sum(net_sales_usd)
                FROM bi_con.kpi_monthly""")[0]
    m.update(KpiFrom=k[0].strftime("%b %Y"), KpiTo=k[1].strftime("%b %Y"), KpiMonths=num(k[2]), AvgTurns=num(k[3], 2),
             AvgDoi=num(k[4], 0), AvgFill=num(k[5], 1), AvgStockout=num(k[6], 1), TotalWaste=usd(k[7]), TotalSales=usd(k[8]))
    m["Warehouses"] = num(one("SELECT count(DISTINCT warehouse_id) FROM bi_con.replenishment_plan"))
    m["Medicines"] = num(one("SELECT count(DISTINCT medicine_id) FROM bi_con.replenishment_plan"))
    # simulator
    s = rows("""SELECT count(DISTINCT sim_run_id), max(tick), sum(rows_committed), count(*), count(DISTINCT thread_name),
                       round(avg(events_per_s)::numeric, 0), count(*) FILTER (WHERE upper(status) <> 'OK'),
                       sum(rows_committed) FILTER (WHERE domain = 'iot'),
                       extract(epoch FROM max(recorded_at) - min(recorded_at)) FROM ops.simulator_event""")[0]
    m.update(SimRuns=num(s[0]), SimTicks=num(s[1]), SimRows=num(s[2]), SimSlices=num(s[3]), SimThreads=num(s[4]),
             SimEventsPerS=num(s[5]), SimFailed=num(s[6]), SimIotRows=num(s[7]), SimMinutes=num((s[8] or 0) / 60, 1))
    # SLA
    sla = dict(rows("SELECT kind, count(*) FROM ops.sla_event GROUP BY 1"))
    m.update(SlaRunOk=num(sla.get("RUN_OK", 0)), SlaMissed=num(sla.get("DEADLINE_MISSED", 0)),
             SlaBreach=num(sla.get("TASK_SLA_BREACH", 0)), SlaRetry=num(sla.get("TASK_RETRY", 0)),
             SlaDags=num(one("SELECT count(DISTINCT dag_id) FROM ops.sla_event")))
    # master DAG
    mr = rows("""SELECT count(*) FILTER (WHERE state = 'success'), count(*) FILTER (WHERE state = 'failed'),
                        round(avg(extract(epoch FROM end_date - start_date)) FILTER (WHERE state = 'success')::numeric / 60, 1)
                 FROM dag_run WHERE dag_id = 'master_constellation'""", AF)[0]
    m.update(MasterOk=num(mr[0]), MasterFailed=num(mr[1]), MasterAvgMin=num(mr[2], 1))
    # query layer
    qp = rows("""SELECT query_name, max(widget), percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE variant='baseline'),
                        percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE variant='optimized'), count(*)
                 FROM ops.query_log WHERE query_name LIKE 'CA%' AND status = 'SUCCESS' GROUP BY 1 ORDER BY 1""")
    both = [(b, o) for _, _, b, o, _ in qp if b and o]
    m["QuerySpeedup"] = num(sum(b for b, _ in both) / sum(o for _, o in both), 1) if both else "--"
    m["QueryExec"] = num(sum(r[4] for r in qp))

    t = ["% generated by scripts/reports/build_con_report_numbers.py"]
    t.append("\\newcommand{\\TabActions}{\\begin{tabular}{l" + "r" * len(log) + "}\\toprule Action & " +
             " & ".join({0: "Base", 1: "Refresh 1", 2: "Refresh 2"}[r[0]] for r in log) + "\\\\\\midrule")
    for a in ACTIONS:
        t.append(tex(a) + " & " + " & ".join(num(act.get((r[0], a), 0)) for r in log) + "\\\\")
    t.append("\\midrule Lines & " + " & ".join(num(r[3]) for r in log) + "\\\\\\bottomrule\\end{tabular}}")
    t.append("\\newcommand{\\TabQueries}{\\begin{tabular}{p{7.4cm}rrr}\\toprule Constellation query (widget) & Baseline ms & "
             "Optimized ms & Speed-up\\\\\\midrule")
    for name, widget, b, o, _ in qp:
        t.append(f"\\texttt{{{tex(name.split('_')[0])}}} {tex(widget.split(': ', 1)[-1][:70])} & {num(b, 1)} & "
                 f"{num(o, 1) if o else '--'} & {num(b / o, 1) + '$' + chr(92) + 'times$' if b and o else '--'}\\\\")
    t.append("\\bottomrule\\end{tabular}}")
    from pipeline.orchestration.sla import DAG_DEADLINES   # DAG-level: real run durations (Airflow) vs the deadline
    runs = {r[0]: r[1:] for r in rows("""SELECT dag_id, count(*) FILTER (WHERE state = 'success'),
                                             max(extract(epoch FROM end_date - start_date)) FILTER (WHERE state = 'success') / 60
                                      FROM dag_run WHERE start_date > now() - interval '30 days' GROUP BY 1""", AF)}
    ev = {(d, kd): n for d, kd, n in rows("SELECT dag_id, kind, count(*) FROM ops.sla_event GROUP BY 1, 2")}
    t.append("\\newcommand{\\TabSla}{\\begin{tabular}{lrrrrr}\\toprule DAG & Deadline min & Runs & Slowest run min & "
             "Deadline misses & Retries\\\\\\midrule")
    for dag, dl in DAG_DEADLINES.items():
        n, slow = runs.get(dag, (0, None))
        t.append(f"\\texttt{{{tex(dag)}}} & {num(dl)} & {num(n)} & {num(slow, 1)} & "
                 f"{num(ev.get((dag, 'DEADLINE_MISSED'), 0))} & {num(ev.get((dag, 'TASK_RETRY'), 0))}\\\\")
    tk = rows("""SELECT count(*) FILTER (WHERE kind = 'RUN_OK'), count(*) FILTER (WHERE kind = 'TASK_SLA_BREACH')
                 FROM ops.sla_event""")[0]
    m["TaskSlaOk"], m["TaskSlaBreach"] = num(tk[0]), num(tk[1])
    t.append("\\bottomrule\\end{tabular}}")
    (OUT / "tables.tex").write_text("\n".join(t) + "\n", encoding="utf-8")
    (OUT / "numbers.tex").write_text("% generated by scripts/reports/build_con_report_numbers.py\n" +
                                     "".join(f"\\newcommand{{\\{k}}}{{{v}}}\n" for k, v in sorted(m.items())), encoding="utf-8")
    print("wrote", OUT / "numbers.tex", "and tables.tex", f"({len(m)} macros)")


if __name__ == "__main__":
    main()
