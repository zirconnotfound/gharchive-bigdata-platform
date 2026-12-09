#!/usr/bin/env python3
"""Trino side of the experiments E1-E3 (standard library only). Expects the coordinator on localhost:8080.

Usage: exp_trino.py SUITE [SUITE ...]     suites: e1 e2 e3 e3-compacted

Round 0 is a warm-up, rounds 1..3 are measured; rounds are interleaved over the configurations. Every run appends
one JSON line to experiments/w10/trino_runs.jsonl; runs already recorded are skipped. For E3 the EXPLAIN ANALYZE
output of every query and layout is stored in experiments/w10/explain/.
"""
from __future__ import annotations

import json
import subprocess
import sys
import time
from pathlib import Path

from trino_bench import fingerprint, run

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "experiments" / "w10"
RUNS = OUT / "trino_runs.jsonl"
SERVER = "http://localhost:8080"
WEEK = ("2025-07-07", "2025-07-13")
SUBSETS = {"S10": ("2025-07-01", "2025-07-11"), "S50": ("2025-07-01", "2025-08-23"),
           "SFULL": ("2025-07-01", "2025-09-30")}
CONTRIB = ("'PushEvent','PullRequestEvent','IssuesEvent','IssueCommentEvent','PullRequestReviewEvent',"
           "'PullRequestReviewCommentEvent','CommitCommentEvent','GollumEvent','ReleaseEvent'")
QUERIES = {
    "q1": """SELECT event_date, event_type, count(*) AS events FROM {events} WHERE {range}
             GROUP BY event_date, event_type""",
    # To fit the per-node memory limit on SFULL in every layout: two aggregation levels instead of count(DISTINCT),
    # and no repository name (one string per (repository, actor) group). Ids, counts and ranking are unchanged.
    "q2": """SELECT repo_id, count(*) AS contributors, sum(events) AS events
             FROM (SELECT repo_id, actor_id, count(*) AS events
                   FROM {events} WHERE {range} AND NOT is_bot AND event_type IN (""" + CONTRIB + """)
                   GROUP BY repo_id, actor_id)
             GROUP BY repo_id ORDER BY contributors DESC, repo_id LIMIT 100""",
    "q3": """SELECT event_date, event_type, count(*) AS events, count(DISTINCT actor_id) AS actors
             FROM {events} WHERE repo_id = 41881900 GROUP BY event_date, event_type""",
    "q4": """WITH org_prs AS (
               SELECT DISTINCT event_id FROM {events}
               WHERE {range} AND event_type = 'PullRequestEvent' AND org_id IS NOT NULL AND action = 'closed'
             ), closed AS (
               SELECT CAST(date_trunc('week', p.created_at) AS date) AS week, p.merged,
                      date_diff('second', p.pr_created_at, p.pr_merged_at) AS seconds
               FROM {pulls} p JOIN org_prs o ON p.event_id = o.event_id
             ), ranked AS (
               SELECT week, merged, seconds, row_number() OVER (PARTITION BY week, merged ORDER BY seconds) AS rn,
                      count(*) OVER (PARTITION BY week, merged) AS n
               FROM closed
             )
             SELECT week, count(*) AS closed_prs, count_if(merged) AS merged_prs,
                    CAST(count_if(merged) AS double) / count(*) AS merge_rate,
                    max(IF(merged AND rn = (n + 1) / 2, seconds / 3600.0)) AS median_hours
             FROM ranked GROUP BY week""",
}


def between(start: str, end: str) -> str:
    return (f"created_at >= TIMESTAMP '{start} 00:00:00' AND "
            f"created_at < date_add('day', 1, TIMESTAMP '{end} 00:00:00')")


def cfg(config: str, query: str, events: str, pulls: str = "lake.silver.pull_request_events",
        window: tuple[str, str] = SUBSETS["SFULL"]) -> dict:
    sql = QUERIES[query].format(events=events, pulls=pulls, range=between(*window))
    return {"config": config, "query": query, "sql": sql}


def suites() -> dict[str, list[dict]]:
    e1 = [cfg(f"E1/{q}/{fmt}", q, ev, pr, WEEK) for q in ("q1", "q2", "q4") for fmt, ev, pr in (
        ("parquet", "files.exp.events", "files.exp.pull_request_events"),
        ("iceberg", "lake.exp.events_week", "lake.exp.pull_request_events_week"))]
    e2 = [cfg(f"E2/q2/{k}", "q2", "lake.silver.events", window=v) for k, v in SUBSETS.items()]
    e3 = [cfg(f"E3/{q}/{x}", q, f"lake.exp.events_{x.lower()}") for q in QUERIES for x in ("L1", "L2", "L3", "L1F")]
    compacted = [cfg(f"E3/{q}/L1F-compacted", q, "lake.exp.events_l1f") for q in QUERIES]
    return {"e1": e1, "e2": e2, "e3": e3, "e3-compacted": compacted}


def register_parquet() -> None:
    """External tables of the E1 plain-Parquet datasets (partition directories event_date=...)."""
    columns = {
        "events": "event_id bigint, event_type varchar, created_at timestamp(6), event_hour integer, actor_id bigint, "
                  "actor_login varchar, is_bot boolean, repo_id bigint, repo_name varchar, repo_owner varchar, "
                  "org_id bigint, org_login varchar, action varchar, src_hour timestamp(6), event_date date",
        "pull_request_events": "event_id bigint, created_at timestamp(6), merged boolean, pr_created_at timestamp(6), "
                               "pr_merged_at timestamp(6), event_date date",
    }
    run(SERVER, "CREATE SCHEMA IF NOT EXISTS files.exp WITH (location = 's3://gh-lake/exp/hive')")
    for table, cols in columns.items():
        run(SERVER, f"CREATE TABLE IF NOT EXISTS files.exp.{table} ({cols}) WITH (format = 'PARQUET', "
                    f"external_location = 's3://gh-lake/exp/parquet/{table}', partitioned_by = ARRAY['event_date'])")
        run(SERVER, f"CALL files.system.sync_partition_metadata('exp', '{table}', 'ADD')")


def filer_tx_bytes() -> int:
    text = subprocess.run(["kubectl", "-n", "storage", "exec", "seaweedfs-filer-0", "--", "cat", "/proc/net/dev"],
                          capture_output=True, text=True, check=True, timeout=60).stdout
    return sum(int(line.split(":")[1].split()[8]) for line in text.splitlines()
               if ":" in line and not line.strip().startswith("lo:"))


def main() -> None:
    (OUT / "explain").mkdir(parents=True, exist_ok=True)
    done = set()
    if RUNS.exists():
        done = {(r["config"], r["round"]) for r in map(json.loads, RUNS.read_text().splitlines())}
    for name in sys.argv[1:]:
        configs = suites()[name]
        if name == "e1":
            register_parquet()
        for rnd in range(4):
            for c in configs:
                if (c["config"], rnd) in done:
                    continue
                tx = filer_tx_bytes()
                rows, st, wall, qid = run(SERVER, c["sql"])
                rec = {"ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "suite": name, "config": c["config"],
                       "round": rnd, "warmup": rnd == 0, "query_id": qid, "wall_s": round(wall, 3),
                       "elapsed_ms": st.get("elapsedTimeMillis"), "cpu_ms": st.get("cpuTimeMillis"),
                       "rows_read": st.get("processedRows"), "bytes_read": st.get("physicalInputBytes"),
                       "splits": st.get("completedSplits"), "peak_memory_bytes": st.get("peakMemoryBytes"),
                       "nodes": st.get("nodes"), "s3_sent_bytes": filer_tx_bytes() - tx,
                       "result_rows": len(rows), "fingerprint": fingerprint(rows)}
                with RUNS.open("a") as fh:
                    fh.write(json.dumps(rec) + "\n")
                print(f"{c['config']:24s} r{rnd} {wall:8.2f}s read {(rec['bytes_read'] or 0) / 1e6:9.1f} MB "
                      f"splits {rec['splits']} fp {rec['fingerprint']}", flush=True)
        if name.startswith("e3"):
            for c in configs:
                rows = run(SERVER, "EXPLAIN ANALYZE " + c["sql"])[0]
                (OUT / "explain" / (c["config"].replace("/", "_") + ".txt")).write_text(rows[0][0] + "\n")
    print("suites finished:", " ".join(sys.argv[1:]))


if __name__ == "__main__":
    main()
