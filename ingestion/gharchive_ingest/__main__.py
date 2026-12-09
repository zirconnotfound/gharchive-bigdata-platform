"""CLI: python -m gharchive_ingest {init-storage|plan|work|status}"""
from __future__ import annotations

import argparse
from datetime import date

from . import manifest, storage, worker
from .sampling import archive_url, iter_sampled_hours, object_key


def main() -> None:
    ap = argparse.ArgumentParser(prog="gharchive_ingest")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init-storage", help="create buckets (raw with Object Lock)")
    p = sub.add_parser("plan", help="register sampled hours in the manifest (idempotent)")
    p.add_argument("--start", required=True, type=date.fromisoformat)
    p.add_argument("--end", required=True, type=date.fromisoformat)
    p.add_argument("--per-day", type=int, default=6)
    p.add_argument("--name", default=None)
    w = sub.add_parser("work", help="process the queue until empty")
    w.add_argument("--lease-seconds", type=int, default=900)
    sub.add_parser("status", help="manifest summary")
    a = ap.parse_args()

    if a.cmd == "init-storage":
        storage.init_buckets(storage.client())
    elif a.cmd == "plan":
        conn = manifest.connect()
        manifest.ensure_schema(conn)
        rows = [(ts, archive_url(ts), object_key(ts)) for ts in iter_sampled_hours(a.start, a.end, a.per_day)]
        name = a.name or f"{a.start}_{a.end}_{a.per_day}h"
        print(f"plan {name}: {len(rows)} hours, {manifest.add_hours(conn, rows, name)} new")
    elif a.cmd == "work":
        worker.run(a.lease_seconds)
    elif a.cmd == "status":
        for status, n, b, ev in manifest.summary(manifest.connect()):
            print(f"{status:12s} files={n:5d} GB={b / 1e9:7.2f} events={ev:,}")


if __name__ == "__main__":
    main()
