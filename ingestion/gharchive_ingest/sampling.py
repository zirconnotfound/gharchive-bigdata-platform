"""Deterministic hour-sampling plan for GH Archive.

Rule (decision D-004): for day index n (0-based from period start), take
`per_day` hours evenly spaced by 24/per_day, rotated by n mod (24/per_day):
    step = 24 // per_day
    hours(n) = { (n mod step) + k*step  for k in 0..per_day-1 }
Every day covers all time-zone bands evenly; every `step` days cover all 24 hours.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone

BASE_URL = "https://data.gharchive.org"
# The server rejects Python's default User-Agent (HTTP 403); use a generic client name.
USER_AGENT = "gharchive-batch-downloader/0.1"


def hours_for_day(n: int, per_day: int) -> list[int]:
    if 24 % per_day:
        raise ValueError("per_day must divide 24")
    step = 24 // per_day
    off = n % step
    return [off + k * step for k in range(per_day)]


def iter_all_hours(start: date, end_inclusive: date):
    d = start
    while d <= end_inclusive:
        for h in range(24):
            yield datetime(d.year, d.month, d.day, h, tzinfo=timezone.utc)
        d += timedelta(days=1)


def iter_sampled_hours(start: date, end_inclusive: date, per_day: int):
    n, d = 0, start
    while d <= end_inclusive:
        for h in hours_for_day(n, per_day):
            yield datetime(d.year, d.month, d.day, h, tzinfo=timezone.utc)
        d += timedelta(days=1)
        n += 1


def archive_name(ts: datetime) -> str:
    # GH Archive file naming: hour without leading zero.
    return f"{ts:%Y-%m-%d}-{ts.hour}.json.gz"


def archive_url(ts: datetime) -> str:
    return f"{BASE_URL}/{archive_name(ts)}"


def object_key(ts: datetime) -> str:
    """Raw-layer key in object storage (Hive-style partitions for convenience)."""
    return f"year={ts:%Y}/month={ts:%m}/day={ts:%d}/{archive_name(ts)}"


def _main() -> None:
    ap = argparse.ArgumentParser(description="Print sampled GH Archive hours")
    ap.add_argument("--start", required=True, type=date.fromisoformat)
    ap.add_argument("--end", required=True, type=date.fromisoformat)
    ap.add_argument("--per-day", type=int, default=4)
    ap.add_argument("--all", action="store_true", help="all 24 hours (no sampling)")
    a = ap.parse_args()
    it = iter_all_hours(a.start, a.end) if a.all else iter_sampled_hours(a.start, a.end, a.per_day)
    for ts in it:
        print(archive_url(ts))


if __name__ == "__main__":
    _main()
