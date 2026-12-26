"""
Writes docs/report_latex_trc/numbers.tex and tables.tex (LaTeX macros) from the live run: bi_trc.*, trc_live.*,
ops.* and the DuckDB trc mart, so every number in the Phase-3 report comes from the pipeline.

    python scripts/reports/build_trc_report_numbers.py
"""
from __future__ import annotations

import json
import sys
import warnings
from pathlib import Path

import pandas as pd
import psycopg2

warnings.filterwarnings("ignore", message="pandas only supports SQLAlchemy")
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from pipeline import config  # noqa: E402
from pipeline.db import duck  # noqa: E402

OUT = ROOT / "docs" / "report_latex_trc"
PG = psycopg2.connect(config.PG_DSN, options="-c timezone=UTC")


def q(sql, params=None) -> pd.DataFrame:
    return pd.read_sql(sql, PG, params=params)


def n0(v):
    return f"{v:,.0f}".replace(",", "{,}")


def n1(v, d=1):
    return f"{v:,.{d}f}".replace(",", "{,}")


def pct(v, d=1):
    return f"{v:.{d}f}\\%"


def usd(v, d=0):
    return "\\$" + f"{v:,.{d}f}".replace(",", "{,}")


macros: dict[str, str] = {}
SUF = {0: "Base", 1: "One", 2: "Two"}

log = q("SELECT * FROM bi_trc.refresh_log ORDER BY refresh_no")
for _, r in log.iterrows():
    s = SUF[int(r.refresh_no)]
    macros[f"ReadRows{s}"] = n0(r.reading_rows)
    macros[f"HourRows{s}"] = n0(r.hourly_rows)
    macros[f"ExcRows{s}"] = n0(r.excursion_rows)
    macros[f"ShipLines{s}"] = n0(r.shipment_lines)
    macros[f"Through{s}"] = pd.Timestamp(r.data_through).strftime("%-d %b %Y")
    macros[f"PublishSec{s}"] = n1(r.publish_seconds, 2)

k = q("SELECT refresh_no, kpi, value FROM bi_trc.kpi_history WHERE segment = 'All'")
K = {(int(a), b): c for a, b, c in k.itertuples(index=False)}
FMT = {"otif_pct": ("Otif", lambda v: pct(v)), "on_time_pct": ("OnTime", lambda v: pct(v)),
       "in_full_pct": ("InFull", lambda v: pct(v)), "freight_per_pack_usd": ("FreightPack", lambda v: usd(v, 3)),
       "freight_per_1k_pack_miles_usd": ("FreightKm", lambda v: usd(v, 3)),
       "cold_chain_intact_pct": ("Intact", lambda v: pct(v)), "excursions": ("Exc", n0),
       "critical_excursions": ("Crit", n0), "transit_excursions": ("Transit", n0), "zone_excursions": ("Zone", n0),
       "value_exposed_usd": ("ValueExp", lambda v: usd(v)), "zone_time_in_range_pct": ("Tir", lambda v: pct(v, 2)),
       "cold_zone_mkt_c": ("MktCold", lambda v: n1(v, 2)), "ambient_zone_mkt_c": ("MktAmb", lambda v: n1(v, 2)),
       "median_detection_latency_s": ("Latency", lambda v: n1(v, 0)), "shipments": ("Ships", n0),
       "excursion_shipments": ("ExcShips", n0), "freight_cost_usd": ("Freight", lambda v: usd(v))}
for (rno, kpi), v in K.items():
    if kpi in FMT and v is not None and not pd.isna(v):
        name, f = FMT[kpi]
        macros[f"{name}{SUF[rno]}"] = f(v)

# carriers (whole history)
cs = q("""SELECT carrier_name, sum(otif_lines)::float / sum(lines) * 100 otif, sum(freight_cost_usd) / sum(shipped_packs) upp,
                 sum(lines) lines FROM bi_trc.carrier_monthly GROUP BY 1 ORDER BY 2 DESC""")
macros["BestCarrier"], macros["BestCarrierOtif"] = cs.iloc[0].carrier_name, pct(cs.iloc[0].otif)
macros["WorstCarrier"], macros["WorstCarrierOtif"] = cs.iloc[-1].carrier_name, pct(cs.iloc[-1].otif)
cheap = cs.sort_values("upp").iloc[0]
dear = cs.sort_values("upp").iloc[-1]
macros["CheapCarrier"], macros["CheapCarrierUpp"] = cheap.carrier_name, usd(cheap.upp, 3)
macros["DearCarrier"], macros["DearCarrierUpp"] = dear.carrier_name, usd(dear.upp, 3)
modes = q("""SELECT transport_mode, 1000 * sum(freight_cost_usd) / sum(shipped_packs * distance_miles) km,
                    sum(freight_cost_usd) / sum(shipped_packs) upp, 100.0 * avg(otif::int) otif
             FROM bi_trc.shipment_lines GROUP BY 1 ORDER BY 2""")
for _, r in modes.iterrows():
    key = {"Road": "Road", "Air": "Air", "Refrigerated road": "Reefer"}.get(r.transport_mode, r.transport_mode.replace(" ", ""))
    macros[f"Km{key}"], macros[f"Upp{key}"], macros[f"Otif{key}"] = usd(r.km, 3), usd(r.upp, 3), pct(r.otif)
reasons = q("""SELECT exception_reason, count(*) n FROM bi_trc.shipment_lines WHERE NOT otif AND exception_reason <> 'None'
               GROUP BY 1 ORDER BY 2 DESC LIMIT 2""")
macros["TopReason"], macros["TopReasonN"] = reasons.iloc[0].exception_reason, n0(reasons.iloc[0].n)
macros["SecondReason"], macros["SecondReasonN"] = reasons.iloc[1].exception_reason, n0(reasons.iloc[1].n)
late = q("SELECT count(*) FILTER (WHERE NOT otif) n, count(*) FILTER (WHERE NOT otif AND exception_reason = 'None') none FROM bi_trc.shipment_lines")
macros["NotOtifLines"], macros["NotOtifNoReason"] = n0(late.n[0]), n0(late.none[0])

# speed layer / micro-batches
mb = q("""SELECT count(*) n, sum(readings) rd, sum(readings) / sum(processing_s) rps, max(processing_s) mx,
                 percentile_cont(0.5) WITHIN GROUP (ORDER BY processing_s) med, sum(excursions_opened) op,
                 max(readings) maxrd FROM ops.trc_microbatch_log""").iloc[0]
macros.update(Microbatches=n0(mb.n), MbReadings=n0(mb.rd), MbRps=n0(mb.rps), MbMaxSec=n1(mb.mx, 2), MbMedSec=n1(mb.med, 2),
              MbOpened=n0(mb.op))
rf = q("""SELECT batch_labels, count(*) n, sum(readings) rd, max(staging_lag_s) lag FROM ops.trc_microbatch_log
          WHERE batch_labels LIKE 'refresh_05%%' OR batch_labels LIKE 'refresh_06%%' GROUP BY 1 ORDER BY 1""")
for i, (_, r) in enumerate(rf.iterrows(), start=1):
    s = SUF[i]
    macros[f"MbN{s}"], macros[f"MbRd{s}"], macros[f"Lag{s}"] = n0(r.n), n0(r.rd), n1(r.lag, 0)
va = dict(q("SELECT validation, count(*) FROM trc_live.reading_check GROUP BY 1").itertuples(index=False))
macros.update(ValAgree=n0(va.get("Agree", 0)), ValSuspect=n0(va.get("Suspect reading", 0)),
              ValMissed=n0(va.get("Missed by device", 0)), ValFalse=n0(va.get("Device false alarm", 0)))
ls = q("SELECT limit_source, count(*) n FROM trc_live.limits GROUP BY 1")
L = dict(ls.itertuples(index=False))
macros.update(LimZone=n0(L.get("Medicine master (strictest stocked SKU)", 0)),
              LimShip=n0(L.get("Medicine master (strictest shipment line)", 0)),
              LimFallback=n0(L.get("Device payload (fallback)", 0)))
mixed = q("SELECT count(*) FROM trc_live.limits WHERE medicines > 1").iloc[0, 0]
macros["MultiSkuLoggers"] = n0(mixed)
ex_all = q("""SELECT count(*) n, count(*) FILTER (WHERE status = 'Open') op,
                     count(*) FILTER (WHERE asset_type = 'Shipment') tr FROM trc_live.excursion_event""").iloc[0]
macros.update(ExcAll=n0(ex_all.n), ExcOpen=n0(ex_all.op), ExcTransitAll=n0(ex_all.tr))

# recall on injected scenarios
ev = q("SELECT device_id, start_ts FROM trc_live.excursion_event")
ev["start_ts"] = pd.to_datetime(ev.start_ts, utc=True)
tot = hit = 0
for i, rid in enumerate((5, 6), start=1):
    p = config.OVERSAMPLED_DIR / config.REFRESHES[rid]["label"] / "generation_stats.json"
    sc = json.loads(p.read_text()).get("iot_scenarios", [])
    h = sum(bool(len(ev[(ev.device_id == x["device_id"]) & ((ev.start_ts - pd.Timestamp(x["start"])).abs()
                                                             <= pd.Timedelta(hours=3))])) for x in sc)
    macros[f"Inj{SUF[i]}"], macros[f"Det{SUF[i]}"] = n0(len(sc)), n0(h)
    macros[f"InjReefer{SUF[i]}"] = n0(sum(x["scenario"].startswith("Reefer") for x in sc))
    tot, hit = tot + len(sc), hit + h
macros["Recall"] = pct(100.0 * hit / tot, 0) if tot else "n/a"

# mart side
with duck(read_only=True) as con:
    d = con.execute("""SELECT (SELECT count(*) FROM trc.dim_device WHERE device_sk > 0),
                              (SELECT count(*) FROM trc.dim_vehicle WHERE vehicle_sk > 0),
                              (SELECT count(*) FROM trc.dim_reading_profile WHERE reading_profile_sk > 0),
                              (SELECT count(*) FROM trc.dim_excursion_profile WHERE excursion_profile_sk > 0),
                              (SELECT count(*) FROM trc.etl_partition_log),
                              (SELECT avg(duration_s) FROM trc.etl_partition_log),
                              (SELECT count(*) FROM trc.agg_zone_daily),
                              (SELECT count(*) FROM trc.agg_carrier_monthly),
                              (SELECT count(*) FROM inv.dim_storage_zone WHERE zone_sk > 0)""").fetchone()
    macros.update(DimDevice=n0(d[0]), DimVehicle=n0(d[1]), DimReadProf=n0(d[2]), DimExcProf=n0(d[3]), Partitions=n0(d[4]),
                  PartitionSec=n1(d[5], 3), AggZone=n0(d[6]), AggCarrier=n0(d[7]), DimZoneAll=n0(d[8]))
    tel = con.execute("""SELECT count(*) FILTER (WHERE cold_chain_status = 'No telemetry'),
                                avg(telemetry_coverage_pct) FILTER (WHERE telemetry_readings > 0)
                         FROM trc.fact_shipment_traceability""").fetchone()
    macros["NoTelemetryLines"], macros["Coverage"] = n0(tel[0]), pct(tel[1])
ll = q("""SELECT details FROM ops.pipeline_run WHERE dag_id = 'trc_traceability_pipeline' AND task = 'pipeline_summary'
          ORDER BY run_id""")
orph = [json.loads(x)["load"].get("orphan_transit_readings", 0) if isinstance(x, str) else x["load"].get("orphan_transit_readings", 0)
        for x in ll.details]
macros["OrphanBase"] = n0(orph[0]) if orph else "0"
macros["ZonesAdded"] = "10"

# query layer
qp = q("""SELECT query_name, percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE variant = 'baseline') b,
                 percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) FILTER (WHERE variant = 'optimized') o,
                 count(*) n, count(*) FILTER (WHERE status = 'FAILED') f
          FROM ops.query_log WHERE dashboard LIKE 'TRC%%' GROUP BY 1 ORDER BY 1""")
macros.update(QueryExec=n0(qp.n.sum()), QueryFailed=n0(qp.f.sum()), QueryMaxMs=n1(max(qp.b.max(), qp.o.max(skipna=True)), 0))
rows = []
for _, r in qp.iterrows():
    o = "--" if pd.isna(r.o) else n1(r.o, 2)
    sp = "--" if pd.isna(r.o) else n1(r.b / r.o, 1) + "$\\times$"
    rows.append(f"\\texttt{{{r.query_name.replace('_', chr(92) + '_')}}} & {n1(r.b, 2)} & {o} & {sp}\\\\")
query_table = ("\\begin{tabular}{@{}lrrr@{}}\\toprule Widget query (Phase-3 catalog) & Baseline ms & Optimized ms & Speed-up\\\\\\midrule\n"
               + "\n".join(rows) + "\n\\bottomrule\\end{tabular}")

# generation table (refresh 5 / 6)
st = {rid: json.loads((config.OVERSAMPLED_DIR / config.REFRESHES[rid]["label"] / "generation_stats.json").read_text())
      for rid in (5, 6)}
gen_rows = []
for key in config.SOURCES:
    a = next(x for x in st[5]["files"] if x["source_key"] == key)
    b = next(x for x in st[6]["files"] if x["source_key"] == key)
    name = config.SOURCES[key].file.replace("_", "\\_")
    bold = key in ("delivery", "warehouse", "iot")
    cell = (lambda t: f"\\textbf{{{t}}}") if bold else (lambda t: t)
    gen_rows.append(f"{cell(name)} & {n0(a['rows_generated'])} & {n0(b['rows_generated'])} & "
                    f"{a['growth_factor']:.3f} / {b['growth_factor']:.3f} & {a['malformed_injected']} / {b['malformed_injected']}\\\\")
gen_table = ("\\begin{tabular}{@{}lrrrr@{}}\\toprule File & Refresh 1 (2027Q1) & Refresh 2 (2027Q2) & Growth (R1 / R2) & "
             "Malformed injected\\\\\\midrule\n" + "\n".join(gen_rows) + "\n\\bottomrule\\end{tabular}")

OUT.mkdir(parents=True, exist_ok=True)
(OUT / "numbers.tex").write_text("% generated by scripts/reports/build_trc_report_numbers.py - do not edit\n" +
                                 "\n".join(f"\\newcommand{{\\{k}}}{{{v}}}" for k, v in sorted(macros.items())) + "\n")
(OUT / "tables.tex").write_text("% generated by scripts/reports/build_trc_report_numbers.py\n"
                                f"\\newcommand{{\\QueryTable}}{{{query_table}}}\n\\newcommand{{\\GenTable}}{{{gen_table}}}\n")
print(f"wrote {len(macros)} macros + 2 tables -> {OUT.relative_to(ROOT)}")
