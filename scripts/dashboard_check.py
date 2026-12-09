#!/usr/bin/env python3
"""Open both dashboards in a headless browser, check every chart request and save a screenshot per dashboard.

Runs inside the bdsp/dashcheck container (see scripts/dashboard-check.sh). Exit code 1 when a chart fails,
returns no rows, or does not load.
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
import urllib.parse
from pathlib import Path

from playwright.sync_api import sync_playwright

URL = os.environ.get("SUPERSET_URL", "http://localhost:8088")
OUT = Path(os.environ.get("OUT_DIR", "/work/experiments/w9"))
STRICT = os.environ.get("STRICT", "1") == "1"  # 0: charts may be empty (data period too short for some analytics)
WEEK = "2025-07-01 : 2025-07-08"
PERIOD_FILTER = urllib.parse.quote(
    f"(NATIVE_FILTER-period:(extraFormData:(time_range:'{WEEK}'),filterState:(value:'{WEEK}'),"
    "id:NATIVE_FILTER-period,ownState:()))")
# (label, slug, query string, number of charts, minimum number of charts returning exactly 7 rows (one per day))
PAGES = [("ecosystem-overview", "ecosystem-overview", "", 13, 0),
         ("ecosystem-overview-one-week", "ecosystem-overview", f"?native_filters={PERIOD_FILTER}", 13, 3),
         ("repository-community", "repository-community", "", 11, 0)]


def main() -> int:
    env = Path("/work/data/secrets/superset.env").read_text(encoding="utf-8")
    password = re.search(r"^SUPERSET_ADMIN_PASSWORD=(\S+)$", env, re.M).group(1)
    OUT.mkdir(parents=True, exist_ok=True)
    failed = False
    report = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1600, "height": 4200})
        page.goto(f"{URL}/login/", wait_until="networkidle", timeout=120_000)
        page.locator("input:visible:not([type=password])").first.fill("admin")
        page.locator("input[type=password]").fill(password)
        page.locator("input[type=password]").press("Enter")
        page.wait_for_url(lambda u: "/login" not in u, timeout=60_000)

        for label, slug, query_string, expected, daily_charts in PAGES:
            charts: dict[str, dict] = {}
            filter_requests: list[int] = []  # HTTP status of filter-option queries (no chart id)

            def on_response(resp, charts=charts, filter_requests=filter_requests):
                if "/api/v1/chart/data" not in resp.url:
                    return
                query = urllib.parse.parse_qs(urllib.parse.urlparse(resp.url).query)
                slice_id = json.loads(query.get("form_data", ["{}"])[0]).get("slice_id")
                if slice_id is None:
                    filter_requests.append(resp.status)
                    return
                slice_id = str(slice_id)
                try:
                    body = resp.json()
                except Exception:  # noqa: BLE001 - non-JSON error page
                    body = {}
                results = body.get("result") or []
                charts[slice_id] = {
                    "http": resp.status,
                    "rows": sum(r.get("rowcount") or 0 for r in results),
                    "error": next((r.get("error") for r in results if r.get("error")), None)
                    or (None if resp.status == 200 else json.dumps(body)[:300]),
                }

            page.on("response", on_response)
            t0 = time.time()
            page.goto(f"{URL}/superset/dashboard/{slug}/{query_string}", wait_until="domcontentloaded", timeout=120_000)
            while time.time() - t0 < 180 and len(charts) < expected:
                page.wait_for_timeout(1000)
            load_s = round(time.time() - t0, 1)
            page.wait_for_timeout(6000)  # rendering and animations
            page.screenshot(path=str(OUT / f"{label}.png"), full_page=True)
            page.remove_listener("response", on_response)
            text = page.inner_text("body")
            problems = {i: c for i, c in charts.items() if c["http"] != 200 or c["error"] or (STRICT and not c["rows"])}
            visible_errors = sorted(set(re.findall(r"(Unexpected error|Data error|No results were returned[^\n]*|"
                                                   r"Visualization type[^\n]*not[^\n]*|error occurred[^\n]*)", text)))
            if not STRICT:
                visible_errors = [e for e in visible_errors if not e.startswith("No results")]
            one_per_day = sum(c["rows"] == 7 for c in charts.values())
            ok = (len(charts) == expected and not problems and not visible_errors and one_per_day >= daily_charts
                  and all(s == 200 for s in filter_requests))
            failed |= not ok
            report.append({"dashboard": label, "ok": ok, "charts_with_7_rows": one_per_day, "charts_expected": expected, "charts_loaded": len(charts),
                           "all_charts_loaded_s": load_s, "filter_requests": filter_requests, "problems": problems, "visible_errors": visible_errors,
                           "rows_per_chart": {i: c["rows"] for i, c in sorted(charts.items())}})
        browser.close()
    (OUT / "dashboard_check.json").write_text(json.dumps(report, indent=1), encoding="utf-8")
    print(json.dumps(report, indent=1))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
