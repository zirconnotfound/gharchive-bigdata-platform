#!/usr/bin/env python3
"""Run the Trino query catalog and record client latency and server statistics (standard library only).

Usage: trino_bench.py [--runs 3] [--only Q1,Q2] [--out experiments/w8/trino_bench.jsonl] [--server http://localhost:8080]

For every query: one warm-up run (discarded), then --runs measured runs. Each measured run appends one JSON line
with wall time, server elapsed/CPU time, rows and bytes read, splits, peak memory and a result fingerprint.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import statistics
import time
import urllib.request
from pathlib import Path


def load_queries(path: Path) -> list[tuple[str, str, str]]:
    out = []
    for block in re.split(r"^-- name: ", path.read_text(encoding="utf-8"), flags=re.M)[1:]:
        head, _, body = block.partition("\n")
        name, _, title = head.partition("|")
        sql = body[: body.rindex(";")]
        out.append((name.strip(), title.strip(), sql.strip()))
    return out


def call(req) -> dict:
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.load(r)


def run(server: str, sql: str) -> tuple[list, dict, float, str]:
    t0 = time.time()
    res = call(urllib.request.Request(f"{server}/v1/statement", data=sql.encode(),
                                      headers={"X-Trino-User": "bench", "X-Trino-Time-Zone": "UTC"}))
    rows: list = []
    while True:
        rows.extend(res.get("data", []))
        if "error" in res:
            raise RuntimeError(res["error"]["message"])
        if "nextUri" not in res:
            break
        res = call(urllib.request.Request(res["nextUri"], headers={"X-Trino-User": "bench"}))
    return rows, res["stats"], time.time() - t0, res["id"]


def fingerprint(rows: list) -> str:
    # Order-independent; floating-point values are rounded because distributed sums differ in the last digits.
    norm = sorted(json.dumps([round(v, 6) if isinstance(v, float) else v for v in r]) for r in rows)
    return hashlib.sha256("\n".join(norm).encode()).hexdigest()[:16]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", default="http://localhost:8080")
    ap.add_argument("--queries", default="trino/queries.sql")
    ap.add_argument("--out", default="experiments/w8/trino_bench.jsonl")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--only", default="")
    ap.add_argument("--label", default="baseline")
    a = ap.parse_args()
    only = set(filter(None, a.only.split(",")))
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    for name, title, sql in load_queries(Path(a.queries)):
        if only and name not in only:
            continue
        run(a.server, sql)  # warm-up
        walls = []
        for i in range(1, a.runs + 1):
            rows, st, wall, qid = run(a.server, sql)
            walls.append(wall)
            rec = {"label": a.label, "query": name, "title": title, "run": i, "query_id": qid, "wall_s": round(wall, 3),
                   "elapsed_ms": st.get("elapsedTimeMillis"), "cpu_ms": st.get("cpuTimeMillis"),
                   "rows_read": st.get("processedRows"), "bytes_read": st.get("physicalInputBytes", st.get("processedBytes")),
                   "processed_bytes": st.get("processedBytes"), "splits": st.get("completedSplits"),
                   "peak_memory_bytes": st.get("peakMemoryBytes"), "nodes": st.get("nodes"), "result_rows": len(rows),
                   "fingerprint": fingerprint(rows), "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
            with out.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(rec) + "\n")
        print(f"{name:8s} median {statistics.median(walls):7.2f}s  min {min(walls):6.2f}  max {max(walls):6.2f}  "
              f"rows_read {rec['rows_read']:>11,}  MB_read {(rec['bytes_read'] or 0) / 1e6:9.1f}  "
              f"peak_MB {(rec['peak_memory_bytes'] or 0) / 1e6:7.0f}  result_rows {rec['result_rows']}", flush=True)


if __name__ == "__main__":
    main()
