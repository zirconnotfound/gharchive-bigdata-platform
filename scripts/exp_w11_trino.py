#!/usr/bin/env python3
"""W11 F4: delete one Trino worker while Q2 is running, then submit Q2 again.

Usage: exp_w11_trino.py [--at-percent 20] [--execute]        default prints the plan and the query only

Needs serving mode with two workers (scripts/trino-up.sh) and the coordinator on localhost:8080. Sequence: one
undisturbed run, one run during which a worker pod is force-deleted, a wait until two workers are active again,
one more run. The reference result is W10 E2/q2/SFULL (experiments/w10/trino_runs.jsonl).
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from statistics import median
from uuid import uuid4

from exp_trino import RUNS, SERVER, suites
from exp_w11 import CONTEXT, OUT, record
from trino_bench import call, fingerprint, run

QUERY_CONFIG = "E2/q2/SFULL"
WORKERS = 2
ACTIVE_WORKERS = "SELECT count(*) FROM system.runtime.nodes WHERE state = 'active' AND NOT coordinator"


def reference() -> dict:
    rows = [json.loads(line) for line in RUNS.read_text(encoding="utf-8").splitlines()]
    runs = [r for r in rows if r["config"] == QUERY_CONFIG and not r["warmup"]]
    identities = {(r["result_rows"], r["fingerprint"]) for r in runs}
    if sorted(r["round"] for r in runs) != [1, 2, 3] or len(identities) != 1:
        raise ValueError(f"Expected three matching W10 measurements of {QUERY_CONFIG}")
    count, digest = identities.pop()
    return {"config": QUERY_CONFIG, "rows": count, "fingerprint": digest,
            "median_wall_s": median(r["wall_s"] for r in runs)}


def kubectl(*args: str) -> str:
    p = subprocess.run(["kubectl", "--context", CONTEXT, "-n", "serving", "--request-timeout=8s", *args],
                       capture_output=True, text=True, encoding="utf-8", timeout=12)
    if p.returncode:
        raise RuntimeError(f"kubectl {args[0]} failed: {p.stderr.strip()}")
    return p.stdout


def ready_workers() -> list[str]:
    pods = json.loads(kubectl("get", "pods", "-l", "app=trino,component=worker", "-o", "json"))["items"]
    return sorted(p["metadata"]["name"] for p in pods
                  if not p["metadata"].get("deletionTimestamp")
                  and any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", [])))


def watch(server: str, sql: str, at_percent: int, inject) -> dict:
    """Run one statement and call inject() once, when the requested share of its splits has completed."""
    started = time.monotonic()
    outcome = {"ok": False, "injected_after_s": None, "error": None, "query_id": None}
    rows: list = []
    try:
        res = call(urllib.request.Request(f"{server}/v1/statement", data=sql.encode(),
                                          headers={"X-Trino-User": "bench", "X-Trino-Time-Zone": "UTC"}))
        while True:
            outcome["query_id"] = res.get("id")
            rows.extend(res.get("data", []))
            if "error" in res:
                outcome["error"] = f"{res['error'].get('errorName')}: {res['error']['message']}"
                break
            if "nextUri" not in res:
                outcome["ok"] = True
                break
            stats = res.get("stats", {})
            total, done = stats.get("totalSplits", 0), stats.get("completedSplits", 0)
            if (outcome["injected_after_s"] is None and stats.get("state") == "RUNNING"
                    and total and 100 * done >= at_percent * total):
                inject({"completed_splits": done, "total_splits": total})
                outcome["injected_after_s"] = round(time.monotonic() - started, 3)
            res = call(urllib.request.Request(res["nextUri"], headers={"X-Trino-User": "bench"}))
    except OSError as exc:  # HTTP error or dropped connection while the cluster reacts to the loss
        outcome["error"] = f"{type(exc).__name__}: {exc}"
    outcome["wall_s"] = round(time.monotonic() - started, 3)
    if outcome["ok"]:
        outcome.update({"rows": len(rows), "fingerprint": fingerprint(rows)})
    return outcome


def wait_workers(server: str, deleted: str | None, timeout: int) -> float:
    """Seconds until Trino accepts queries and reports two active workers with Ready pods."""
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        try:
            pods = ready_workers()
            if len(pods) == WORKERS and deleted not in pods and run(server, ACTIVE_WORKERS)[0][0][0] == WORKERS:
                return round(time.monotonic() - started, 1)
        except (OSError, RuntimeError):
            pass
        time.sleep(3)
    raise RuntimeError(f"{WORKERS} workers were not active again within {timeout} s")


def matches(outcome: dict, ref: dict) -> bool:
    return bool(outcome["ok"] and outcome["rows"] == ref["rows"] and outcome["fingerprint"] == ref["fingerprint"])


def experiment(server: str, sql: str, ref: dict, at_percent: int, name: str) -> int:
    if sys.platform != "linux":
        raise RuntimeError(f"Live execution requires WSL Debian in context {CONTEXT}")
    wait_workers(server, None, 120)
    workers = ready_workers()
    if len(workers) != WORKERS:
        raise RuntimeError(f"{WORKERS} Ready Trino workers are required, found {len(workers)}")
    path = OUT / name
    path.mkdir(parents=True)
    (path / "query.sql").write_text(sql + "\n", encoding="utf-8")

    control = watch(server, sql, 101, lambda _: None)  # also the warm-up
    record(path, "control", **control)
    if not matches(control, ref):
        raise RuntimeError(f"The undisturbed run does not reproduce W10: {control}")

    victim = workers[0]
    killed: dict = {}

    def kill(progress):
        killed.update(pod=victim, **progress)
        record(path, "fault_requested", **killed)
        kubectl("delete", "pod", victim, "--grace-period=0", "--force", "--wait=false")
        record(path, "fault_accepted", **killed)

    faulted = watch(server, sql, at_percent, kill)
    record(path, "faulted_run", **faulted)
    summary = {"application": name, "mode": "f4", "baseline": ref, "control": control, "fault": killed or None,
               "faulted_run": faulted, "workers_active_after_s": None, "resubmitted_run": None, "valid": False}
    if killed:
        summary["workers_active_after_s"] = wait_workers(server, victim, 300)
        record(path, "workers_active", after_s=summary["workers_active_after_s"])
        resubmitted = watch(server, sql, 101, lambda _: None)
        record(path, "resubmitted_run", **resubmitted)
        summary["resubmitted_run"] = resubmitted
        # The scenario holds when the running query fails and the same query succeeds afterwards.
        summary["valid"] = not faulted["ok"] and matches(resubmitted, ref)
    (path / "result.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(f"{name}: fault={'yes' if killed else 'no'}; query_failed={not faulted['ok']}; valid={summary['valid']}",
          flush=True)
    return 0 if summary["valid"] else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--at-percent", type=int, default=20, choices=range(1, 100), metavar="1–99")
    parser.add_argument("--server", default=SERVER)
    parser.add_argument("--execute", action="store_true", help="run in WSL; default prints the plan only")
    args = parser.parse_args()
    sql = next(c["sql"] for c in suites()["e2"] if c["config"] == QUERY_CONFIG)
    ref = reference()
    if not args.execute:
        print(f"-- W10 reference: {ref['rows']} rows, fingerprint {ref['fingerprint']}, "
              f"median {ref['median_wall_s']:.3f} s")
        print(f"-- F4 force-deletes one worker after {args.at_percent}% of the splits have completed")
        print(sql)
        return 0
    name = f"w11-f4-{datetime.now(timezone.utc).strftime('%m%d-%H%M%S')}-{uuid4().hex[:5]}"
    try:
        return experiment(args.server, sql, ref, args.at_percent, name)
    except (RuntimeError, subprocess.SubprocessError, OSError) as exc:
        path = OUT / name
        if path.is_dir():
            record(path, "error", message=str(exc))
        print(f"{name}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
