"""W1: HEAD-scan every hourly GH Archive file in a period to measure real sizes.

Usage: python explore/head_scan.py --start 2025-04-01 --end 2025-09-30 --out explore/output/size_scan.csv
"""
from __future__ import annotations

import argparse
import csv
import sys
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion"))
from gharchive_ingest.sampling import USER_AGENT, archive_url, iter_all_hours  # noqa: E402


def head(ts):
    url = archive_url(ts)
    for _ in range(3):
        try:
            req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=30) as r:
                return ts, r.status, int(r.headers.get("Content-Length", -1))
        except urllib.error.HTTPError as e:
            return ts, e.code, -1
        except Exception:
            continue
    return ts, 0, -1


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True, type=date.fromisoformat)
    ap.add_argument("--end", required=True, type=date.fromisoformat)
    ap.add_argument("--out", required=True)
    ap.add_argument("--workers", type=int, default=32)
    a = ap.parse_args()
    hours = list(iter_all_hours(a.start, a.end))
    with ThreadPoolExecutor(a.workers) as ex:
        rows = list(ex.map(head, hours))
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["hour_utc", "http_status", "bytes"])
        for ts, st, b in rows:
            w.writerow([ts.strftime("%Y-%m-%dT%H"), st, b])
    ok = [b for _, st, b in rows if st == 200]
    print(f"files={len(rows)} ok={len(ok)} total_gb={sum(ok)/1e9:.1f}")


if __name__ == "__main__":
    main()
