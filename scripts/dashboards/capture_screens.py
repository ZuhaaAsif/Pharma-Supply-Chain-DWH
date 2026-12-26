"""
Captures REAL screenshots of the running stack (Grafana BI + DE dashboards, Airflow) after a pipeline
stage, for the report / video / refresh evidence:

    python scripts/dashboards/capture_screens.py base        # after the base load
    python scripts/dashboards/capture_screens.py r1          # after refresh 1
    python scripts/dashboards/capture_screens.py r2          # after refresh 2
    python scripts/dashboards/capture_screens.py base --phase 2    # Phase 2 (IER inventory dashboards) -> docs/dashboards/p2/<stage>
    python scripts/dashboards/capture_screens.py base --phase 3    # Phase 3 (TRC traceability dashboards) -> docs/dashboards/p3/<stage>
    python scripts/dashboards/capture_screens.py r1 --phase 4      # Phase 4 (CON 360 + unified DE dashboards) -> docs/dashboards/p4/<stage>

-> docs/dashboards/m2/<stage>/*.png   (uses the locally installed Chrome through Playwright)
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[2]
GRAFANA = os.getenv("GRAFANA_URL", "http://localhost:3000")
AIRFLOW = os.getenv("AIRFLOW_URL", "http://localhost:8080")
USER, PWD = "admin", os.getenv("GRAFANA_ADMIN_PASSWORD", "admin")
QUIET_S = 4.0
RANGE = "from=2023-01-01T00:00:00.000Z&to=2026-12-31T23:59:59.000Z"

BI = [("bi_0_overview", "sdi-bi-overview"), ("bi_A_hospital", "sdi-bi-hospital"),
      ("bi_B_channel", "sdi-bi-channel"), ("bi_C_movers", "sdi-bi-movers")]
IER = [("ier_0_overview", "ier-bi-overview"), ("ier_A_stock", "ier-bi-stock"),
       ("ier_B_expiry", "ier-bi-expiry"), ("ier_C_fefo", "ier-bi-fefo")]
TRC = [("trc_0_overview", "trc-bi-overview"), ("trc_A_heatmaps", "trc-bi-heatmaps"),
       ("trc_B_carriers", "trc-bi-carriers"), ("trc_C_traceability", "trc-bi-traceability")]
RANGE_P3 = "from=2023-01-01T00:00:00.000Z&to=2027-07-05T23:59:59.000Z"
CON = [("con_1_360", "con-360-inventory")]
CON_DE = [("con_2_de", "con-de-observability")]
RANGE_P4 = "from=2023-01-01T00:00:00.000Z&to=2027-12-31T23:59:59.000Z"
DE = [("de_1_batch", "sdi-batch-ingestion"), ("de_2_stream", "sdi-stream-ingestion"),
      ("de_3_storage", "sdi-storage"), ("de_4_query", "sdi-query-performance")]


def grafana(page, uid: str, out: Path, query: str = RANGE, height: int = 2200) -> None:
    """Screenshot once every panel query has come back. Readiness = Grafana's own data requests
    (/api/ds/query) have all finished and none started for QUIET_S seconds - DOM loading markers vary by
    Grafana version, the network does not. Slow laptops get up to 4 minutes."""
    inflight, done = set(), {"n": 0, "last": time.time()}

    def started(req):
        if "/api/ds/query" in req.url:
            inflight.add(req)
            done["last"] = time.time()

    def finished(req):
        if req in inflight:
            inflight.discard(req)
            done["n"] += 1
            done["last"] = time.time()

    page.on("request", started)
    page.on("requestfinished", finished)
    page.on("requestfailed", finished)
    try:
        page.set_viewport_size({"width": 1920, "height": height})
        # refresh=1h: switch the 30 s auto-refresh off during capture (a reload mid-shot blanks panels)
        page.goto(f"{GRAFANA}/d/{uid}?orgId=1&kiosk&refresh=1h&{query}", wait_until="domcontentloaded", timeout=120000)
        t0 = time.time()
        while time.time() - t0 < 240:
            page.wait_for_timeout(500)                      # lets Playwright deliver request events
            if done["n"] > 0 and not inflight and time.time() - done["last"] > QUIET_S:
                break
        page.wait_for_timeout(2500)                         # final paint (charts animate in)
        page.screenshot(path=str(out), full_page=True)
    finally:
        page.remove_listener("request", started)
        page.remove_listener("requestfinished", finished)
        page.remove_listener("requestfailed", finished)
    print("  ", out.relative_to(ROOT))


def main(stage: str, phase: int = 1) -> None:
    out = ROOT / "docs" / "dashboards" / {1: "m2", 2: "p2", 3: "p3", 4: "p4"}[phase] / stage
    out.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="chrome", headless=True)
        ctx = browser.new_context(device_scale_factor=1)
        page = ctx.new_page()
        # Grafana's UI ignores HTTP basic credentials, and with the default password the form shows a
        # "change password" step on the same /login URL. Logging in through the context's request API sets the
        # grafana_session cookie for every page in this context, with no UI steps.
        r = ctx.request.post(f"{GRAFANA}/login", data={"user": USER, "password": PWD})
        if not r.ok:
            raise SystemExit(f"Grafana login failed: {r.status} {r.text()[:200]}")
        for name, uid in {1: BI, 2: IER, 3: TRC, 4: CON}[phase]:
            grafana(page, uid, out / f"{name}.png", height={1: 2200, 2: 2600, 3: 3000, 4: 5600}[phase],
                    query={3: RANGE_P3, 4: RANGE_P4}.get(phase, RANGE))
        for name, uid in (CON_DE if phase == 4 else DE):
            grafana(page, uid, out / f"{name}.png", query="from=now-24h&to=now", height=3800 if phase == 4 else 1500)
        # Airflow: DAG list + grid of each SDI DAG (simple auth manager, all-admins -> no login)
        page.set_viewport_size({"width": 1920, "height": 1080})
        pages = (("airflow_dags", "/dags?tags=sdi"), ("airflow_batch_grid", "/dags/sdi_batch_pipeline"),
                 ("airflow_bi_grid", "/dags/sdi_bi_refresh"), ("airflow_oversampling_grid", "/dags/sdi_oversampling"),
                 ("airflow_assets", "/assets"))
        if phase == 2:
            pages = (("airflow_dags", "/dags"), ("airflow_ier_grid", "/dags/ier_inventory_pipeline"),
                     ("airflow_ier_bi_grid", "/dags/ier_bi_refresh"), ("airflow_oversampling_grid", "/dags/sdi_oversampling"),
                     ("airflow_assets", "/assets"))
        if phase == 3:
            pages = (("airflow_dags", "/dags?tags=trc"), ("airflow_trc_microbatch_grid", "/dags/trc_telemetry_microbatch"),
                     ("airflow_trc_grid", "/dags/trc_traceability_pipeline"), ("airflow_trc_bi_grid", "/dags/trc_bi_refresh"),
                     ("airflow_assets", "/assets"))
        if phase == 4:
            pages = (("airflow_dags", "/dags"), ("airflow_master_grid", "/dags/master_constellation"),
                     ("airflow_simulator_grid", "/dags/con_realtime_simulator"), ("airflow_assets", "/assets"))
        for name, path in pages:
            try:
                page.goto(AIRFLOW + path, wait_until="networkidle")
                time.sleep(3)
                page.screenshot(path=str(out / f"{name}.png"))
                print("  ", (out / f"{name}.png").relative_to(ROOT))
            except Exception as e:  # Airflow UI is optional for the evidence
                print("   airflow capture skipped:", name, e)
        browser.close()


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    ph = int(sys.argv[sys.argv.index("--phase") + 1]) if "--phase" in sys.argv else 1
    args = [a for a in args if a != str(ph)] if "--phase" in sys.argv else args
    main(args[0] if args else "adhoc", ph)
