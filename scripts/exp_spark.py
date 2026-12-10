#!/usr/bin/env python3
"""Run Spark experiment matrices (W10), one SparkApplication per measured run (standard library only).

Usage: exp_spark.py SUITE [SUITE ...] [--dry-run]
Suites: pilot pilot-parse-x1 e1 e2-wagg e2-parse e3-write e3-wagg e4-wagg e4-parse
        e4-wagg-rerun e4-parse-rerun

Rounds are interleaved: round 0 (warm-up, when the suite has one) over all configurations, then rounds 1..3.
A run already recorded as ok in experiments/w10/spark_runs.jsonl is skipped, so the script can be restarted.
Around each application the harness records node CPU and memory samples, VM CPU utilisation, swap traffic and the
bytes sent by the S3 gateway. A run during which the host was suspended is repeated. It stops when a disk guard is violated or two consecutive runs fail.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "experiments" / "w10"
RUNS = OUT / "spark_runs.jsonl"
MIN_FREE_GB = {"/mnt/d": 10, "/mnt/c": 8}
MAX_SAMPLE_GAP_S = 60  # samples are about 5 s apart
ATTEMPTS_IF_SUSPENDED = 3
EXP = "s3a://gh-lake/exp"
E4_RERUN_IMAGE = "bdsp/spark:0.11"
SUBSETS = {"S10": ("2025-07-01", "2025-07-11"), "S50": ("2025-07-01", "2025-08-23"),
           "SFULL": ("2025-07-01", "2025-09-30")}


def cfg(config: str, workload: str, executors: int = 3, shuffle: int = 128, *,
        image: str = "bdsp/spark:0.10", **args) -> dict:
    return {"config": config, "workload": workload, "executors": executors, "shuffle": shuffle,
            "image": image, "args": args}


def week_sources() -> dict[str, dict]:
    return {
        "raw-inferred": {"source": f"raw-inferred:{EXP}/raw-gz/*.json.gz"},
        "raw-gz": {"source": f"raw:{EXP}/raw-gz/*.json.gz"},
        # the same archives read from the raw tier (host NTFS), to quantify the storage-device effect
        "raw-gz-rawtier": {"source": "raw:s3a://gh-raw/year=2025/month=07/day={07,08,09,10,11,12,13}/*.json.gz"},
        "payload-parquet": {"source": f"payload:{EXP}/payload"},
        "parquet": {"source": f"parquet:{EXP}/parquet"},
        "iceberg": {"source": "iceberg:exp:_week"},
        # two-day subset, for the uncompressed JSON comparison
        "2d-raw-gz": {"source": f"raw:{EXP}/raw-gz/2025-07-0[78]-*.json.gz"},
        "2d-json": {"source": f"raw:{EXP}/json/*.txt"},
    }


def suites() -> dict[str, dict]:
    e1 = [cfg(f"E1/{w}/{name}", w, shuffle=48, **src) for w in ("q1", "q2", "q4") for name, src in week_sources().items()]
    e4_parse_args = {"start": "2025-07-07", "end": "2025-07-14", "batch_days": 2}

    def wagg(exp, name, ex, source="silver", sub="SFULL", **options):
        start, end = SUBSETS[sub]
        return cfg(f"{exp}/wagg/{name}", "wagg", ex, source=source, start=start, end=end, **options)

    return {
        "pilot": {"rounds": [1], "runs": [cfg("pilot/parse-4d-x3", "parse", 3, 48, start="2025-07-07", end="2025-07-10",
                                              batch_days=2)]},
        "pilot-parse-x1": {"rounds": [1], "runs": [
            cfg("pilot/parse-8d-x1-disk", "parse", 1, 48, image=E4_RERUN_IMAGE,
                parse_cache="disk", **e4_parse_args)]},
        "e1": {"rounds": [0, 1, 2, 3], "runs": e1},
        # SFULL at 3 executors is shared by E2 and E4 (same configuration id).
        "e2-wagg": {"rounds": [0, 1, 2, 3], "runs": [wagg("E2", "S10-x3", 3, sub="S10"),
                                                     wagg("E2", "S50-x3", 3, sub="S50"), wagg("E2", "SFULL-x3", 3)]},
        "e4-wagg": {"rounds": [0, 1, 2, 3], "runs": [wagg("E4", "SFULL-x1", 1), wagg("E4", "SFULL-x2", 2),
                                                     wagg("E2", "SFULL-x3", 3)]},
        "e4-wagg-rerun": {"rounds": [0, 1, 2, 3], "runs": [
            wagg("E4", f"SFULL-x{n}-rerun", n, image=E4_RERUN_IMAGE) for n in (1, 2, 3)]},
        # W-PARSE runs are long: no separate warm-up round (each application reads the archives from the raw tier).
        "e2-parse": {"rounds": [1, 2, 3], "runs": [
            cfg(f"E2/parse/{k}-x3", "parse", 3, 48, start=v[0], end=v[1], batch_days=2)
            for k, v in SUBSETS.items()]},
        "e4-parse": {"rounds": [0, 1, 2, 3], "runs": [
            cfg(f"E4/parse/8d-x{n}", "parse", n, 48, **e4_parse_args) for n in (1, 2, 3)]},
        "e4-parse-rerun": {"rounds": [0, 1, 2, 3], "runs": [
            cfg(f"E4/parse/8d-x{n}-disk", "parse", n, 48, image=E4_RERUN_IMAGE,
                parse_cache="disk", **e4_parse_args) for n in (1, 2, 3)]},
        "e3-write": {"rounds": [1, 2, 3], "runs": [
            cfg(f"E3/write/{x}", "write", 3, 128, layout=x) for x in ("L1", "L2", "L3", "L1F")]},
        "e3-wagg": {"rounds": [0, 1, 2, 3], "runs": [
            wagg("E3", x, 3, source=f"events:exp.events_{x.lower()}") for x in ("L1", "L2", "L3")]},
    }


def sh(*cmd: str, check: bool = True) -> str:
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
    if check and p.returncode:
        raise RuntimeError(f"{' '.join(cmd)}: {p.stderr.strip()}")
    return p.stdout


def cpu_times() -> tuple[int, int]:
    v = [int(x) for x in Path("/proc/stat").read_text().split("\n")[0].split()[1:9]]
    return sum(v) - v[3] - v[4], sum(v)  # busy (not idle, not iowait), total


def busy_percent(a: tuple[int, int], b: tuple[int, int]) -> float:
    return round(100 * (b[0] - a[0]) / max(1, b[1] - a[1]), 1)


def swap_pages() -> tuple[int, int]:
    d = dict(line.split() for line in Path("/proc/vmstat").read_text().splitlines())
    return int(d["pswpin"]), int(d["pswpout"])


def filer_tx_bytes() -> int:
    text = sh("kubectl", "-n", "storage", "exec", "seaweedfs-filer-0", "--", "cat", "/proc/net/dev")
    return sum(int(line.split(":")[1].split()[8]) for line in text.splitlines()
               if ":" in line and not line.strip().startswith("lo:"))


class Sampler(threading.Thread):
    """Every 5 s: VM-wide CPU utilisation and `kubectl top nodes` (CPU millicores, memory MiB per node)."""

    def __init__(self):
        super().__init__(daemon=True)
        self.stop_flag, self.samples = threading.Event(), []

    def run(self):
        prev = cpu_times()
        while not self.stop_flag.wait(5):
            cur = cpu_times()
            nodes = {}
            for line in sh("kubectl", "top", "nodes", "--no-headers", check=False).splitlines():
                f = line.split()
                if len(f) >= 4 and f[1].endswith("m"):
                    nodes[f[0].replace("k3d-bdsp-", "")] = [int(f[1][:-1]), int(f[3].rstrip("Mi"))]
            self.samples.append({"t": round(time.time(), 1), "vm_cpu": busy_percent(prev, cur), "nodes": nodes})
            prev = cur


def guard() -> None:
    for path, need in MIN_FREE_GB.items():
        free = shutil.disk_usage(path).free / 1e9
        if free < need:
            raise SystemExit(f"STOP: {free:.1f} GB free on {path}, below the {need} GB guard")


def wait_quiet(limit: float = 20.0, timeout: int = 600) -> float:
    t0 = time.time()
    while True:
        a = cpu_times()
        time.sleep(5)
        busy = busy_percent(a, cpu_times())
        if busy <= limit or time.time() - t0 > timeout:
            return busy


def reclaim_space() -> None:
    """Give the disk space of dropped tables back (SeaweedFS keeps deleted data until a vacuum)."""
    p = subprocess.run(["kubectl", "-n", "storage", "exec", "-i", "seaweedfs-master-0", "--", "weed", "shell",
                        "-master=localhost:9333"], input="lock\nvolume.vacuum -garbageThreshold=0.05\nunlock\n",
                       capture_output=True, text=True, timeout=1800)
    if p.returncode:
        print(f"vacuum failed: {p.stderr.strip()[-300:]}", flush=True)


def render_manifest(c: dict, app_name: str = "exp-bench") -> str:
    args = ["--workload", c["workload"], "--executors", str(c["executors"])]
    for k, v in c["args"].items():
        args += [f"--{k.replace('_', '-')}", str(v)]
    manifest = (ROOT / "spark/apps/exp-bench.template.yaml").read_text()
    return (manifest.replace("  name: exp-bench\n", f"  name: {app_name}\n", 1)
            .replace("@IMAGE@", c["image"]).replace("@ARGS@", json.dumps(args))
            .replace("@EXECUTORS@", str(c["executors"])).replace("@SHUFFLE@", str(c["shuffle"])))


def submit(c: dict) -> tuple[str, dict | None, str]:
    manifest = render_manifest(c)
    sh("kubectl", "-n", "spark", "delete", "sparkapplication", "exp-bench", "--ignore-not-found")
    sh("kubectl", "-n", "spark", "wait", "--for=delete", "pod/exp-bench-driver", "--timeout=180s", check=False)
    sh("kubectl", "-n", "spark", "wait", "--for=delete", "pod", "-l", "spark-role=executor", "--timeout=180s",
       check=False)
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as fh:
        fh.write(manifest)
    sh("kubectl", "apply", "-f", fh.name)
    os.unlink(fh.name)
    t0, state = time.time(), ""
    while state not in ("COMPLETED", "FAILED", "SUBMISSION_FAILED"):
        time.sleep(5)
        state = sh("kubectl", "-n", "spark", "get", "sparkapplication", "exp-bench", "-o",
                   "jsonpath={.status.applicationState.state}", check=False).strip()
        if time.time() - t0 > 7200:
            state = "TIMEOUT"
            break
    log = sh("kubectl", "-n", "spark", "logs", "exp-bench-driver", "--tail=4000", check=False)
    lines = [x for x in log.splitlines() if x.startswith("BDSP_RESULT ")]
    result = json.loads(lines[-1][len("BDSP_RESULT "):]) if lines else None
    return state, result, log


def done_runs() -> set[tuple[str, int]]:
    if not RUNS.exists():
        return set()
    return {(r["config"], r["round"]) for r in map(json.loads, RUNS.read_text().splitlines()) if r["status"] == "ok"}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("suites", nargs="+")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "samples").mkdir(exist_ok=True)
    failures = 0
    for name in a.suites:
        suite = suites()[name]
        for rnd in suite["rounds"]:
            for c in suite["runs"]:
                if (c["config"], rnd) in done_runs():
                    continue
                if a.dry_run:
                    print(name, rnd, c["config"], c["args"])
                    continue
                for attempt in range(1, ATTEMPTS_IF_SUSPENDED + 1):
                    guard()
                    idle = wait_quiet()
                    tx, swap, cpu = filer_tx_bytes(), swap_pages(), cpu_times()
                    sampler = Sampler()
                    sampler.start()
                    t0 = time.time()
                    state, result, log = submit(c)
                    sampler.stop_flag.set()
                    sampler.join(timeout=30)
                    # A long pause between samples means the host was suspended: the timing is not usable.
                    times = [t0] + [x["t"] for x in sampler.samples] + [time.time()]
                    gap = round(max(b - a_ for a_, b in zip(times, times[1:])), 1)
                    status = "ok" if state == "COMPLETED" and result else "failed"
                    if gap > MAX_SAMPLE_GAP_S:
                        status = "suspended"
                    if status != "suspended" or attempt == ATTEMPTS_IF_SUSPENDED:
                        break
                    print(f"host suspended for up to {gap:.0f} s during {c['config']} r{rnd}; repeating the run", flush=True)
                s_in, s_out = swap_pages()
                # CPU utilisation inside the measured window only (samples carry timestamps).
                window = [x for x in sampler.samples if result and result["started_epoch"] + 4 <= x["t"]
                          <= result["started_epoch"] + result["seconds"] + 1]
                rec = {"ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "suite": name, "config": c["config"],
                       "round": rnd, "warmup": rnd == 0, "status": status, "state": state,
                       "attempt": attempt, "max_sample_gap_s": gap,
                       "app_wall_s": round(time.time() - t0, 1), "idle_busy_before_pct": idle,
                       "vm_cpu_pct_avg": busy_percent(cpu, cpu_times()),
                       "vm_cpu_pct_window": round(sum(x["vm_cpu"] for x in window) / len(window), 1) if window else None,
                       "swap_in_mb": round((s_in - swap[0]) * 4 / 1024, 1),
                       "swap_out_mb": round((s_out - swap[1]) * 4 / 1024, 1),
                       "s3_sent_bytes": filer_tx_bytes() - tx, "result": result}
                with RUNS.open("a") as fh:
                    fh.write(json.dumps(rec) + "\n")
                key = c["config"].replace("/", "_") + f"_r{rnd}"
                (OUT / "samples" / f"{key}.json").write_text(json.dumps(sampler.samples))
                if c["workload"] == "parse":
                    reclaim_space()  # outside the measured window; the next run waits for an idle machine
                m = (result or {}).get("metrics", {})
                print(f"{time.strftime('%H:%M:%S')} {c['config']:34s} r{rnd} {status:6s} "
                      f"{(result or {}).get('seconds', 0):8.1f}s app {rec['app_wall_s']:7.1f}s cpu {rec['vm_cpu_pct_window']} "
                      f"swap_out {rec['swap_out_mb']} failed_tasks {m.get('numFailedTasks')} executors {m.get('executors_seen')} "
                      f"fp {(result or {}).get('fingerprint')}", flush=True)
                if status == "ok":
                    failures = 0
                else:
                    (OUT / "samples" / f"{key}.driver.log").write_text(log[-200000:])
                    failures += 1
                    if failures >= 2:
                        raise SystemExit("STOP: two consecutive failed runs")
    print("suites finished:", " ".join(a.suites))


if __name__ == "__main__":
    sys.exit(main())
