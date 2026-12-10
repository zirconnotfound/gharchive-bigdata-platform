#!/usr/bin/env python3
"""Plan or run one W11 experiment on Spark; without --execute only the manifest is printed.

control  W-AGG without a fault
f1       delete one executor pod during a W-AGG shuffle-map stage
f2       stop one k3d agent node (docker stop) during a W-AGG shuffle-map stage, then start it again
f3       delete the driver during a W-PARSE Iceberg write, inspect the tables, re-run on top of them
explain  E6: capture plans and stage metrics (--workload wagg|wjoin, --salt, --approx-rsd, --aqe)
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from urllib.parse import quote
from uuid import uuid4

from exp_spark import MAX_SAMPLE_GAP_S, ROOT, RUNS, guard, render_manifest, suites


CONTEXT = "k3d-bdsp"
NAMESPACE = "spark"
W10_CONFIG = "E4/wagg/SFULL-x3-rerun"
PLAN_IMAGE = "bdsp/spark:0.12"
PARSE_CONFIG = "E4/parse/8d-x3-disk"
NODE_PREFIX = "k3d-bdsp-agent-"
TERMINAL = {"COMPLETED", "FAILED", "SUBMISSION_FAILED"}
OUT = ROOT / "experiments" / "w11"
APP_LABEL = "sparkoperator.k8s.io/app-name"
SELECTOR_LABEL = "spark-app-selector"
EXECUTOR_LABEL = "spark-exec-id"


def baseline(config: str = W10_CONFIG) -> dict:
    rows = [json.loads(line) for line in RUNS.read_text(encoding="utf-8").splitlines()]
    runs = [r for r in rows if r["config"] == config and r["status"] == "ok" and not r["warmup"]]
    identities = {(r["result"]["result_rows"], r["result"]["fingerprint"]) for r in runs}
    if sorted(r["round"] for r in runs) != [1, 2, 3] or len(identities) != 1:
        raise ValueError(f"Expected three matching W10 measurements of {config}")
    count, fingerprint = identities.pop()
    times = [r["result"]["seconds"] for r in runs]
    return {"config": config, "rows": count, "fingerprint": fingerprint,
            "median_s": median(times), "range_s": [min(times), max(times)]}


def make_manifest(mode: str, name: str, aqe: str, workload: str = "wagg", salt: int = 0,
                  approx_rsd: float = 0.0) -> str:
    cfg = next(r for r in suites()["e4-wagg-rerun"]["runs"] if r["config"] == W10_CONFIG)
    if mode == "explain":
        args = {**cfg["args"], "capture_plan": "formatted", "aqe": aqe}
        if salt:
            args["salt"] = salt
        if approx_rsd:
            args["approx_rsd"] = approx_rsd
        cfg = {**cfg, "image": PLAN_IMAGE, "workload": workload, "args": args}
    return render_manifest(cfg, name)


def parse_manifest(name: str, workload: str = "parse", keep_tables: bool = False) -> str:
    """W-PARSE of the W10 scale-out series (3 executors), or the inspection of the tables it writes."""
    cfg = next(r for r in suites()["e4-parse-rerun"]["runs"] if r["config"] == PARSE_CONFIG)
    args = dict(cfg["args"]) if workload == "parse" else {}
    if keep_tables:
        args["keep_tables"] = 1
    return render_manifest({**cfg, "image": PLAN_IMAGE, "workload": workload, "args": args}, name)


def qualified_stages(stages: list[dict], progress: int) -> list[dict]:
    """Find active shuffle producers that have reached the requested fraction."""
    return [s for s in stages if s["status"] == "ACTIVE" and s.get("numActiveTasks", 0)
            and s.get("numTasks", 0) and s.get("shuffleWriteBytes", 0) > 0
            and 100 * s.get("numCompleteTasks", 0) >= progress * s["numTasks"]]


def eligible_executors(pods: list[dict], driver: dict, app_name: str) -> dict[str, dict]:
    """Link Running executor pods to the same Spark application attempt as the driver."""
    labels = driver["metadata"].get("labels", {})
    selector = labels.get(SELECTOR_LABEL)
    if labels.get(APP_LABEL) != app_name or labels.get("spark-role") != "driver" or not selector:
        return {}
    result = {}
    for pod in pods:
        metadata = pod["metadata"]
        labels = metadata.get("labels", {})
        identity = labels.get(EXECUTOR_LABEL)
        owners = {ref["uid"] for ref in metadata.get("ownerReferences", []) if ref["kind"] == "Pod"}
        if (identity and labels.get(APP_LABEL) == app_name and labels.get(SELECTOR_LABEL) == selector
                and labels.get("spark-role") == "executor" and metadata.get("namespace") == NAMESPACE
                and metadata.get("uid") and not metadata.get("deletionTimestamp")
                and (not owners or driver["metadata"]["uid"] in owners)
                and pod.get("status", {}).get("phase") == "Running"):
            result[identity] = pod
    return result


def pick_executor(tasks: list[dict], eligible: dict[str, dict]) -> tuple[str, dict] | None:
    completed: Counter[str] = Counter()
    for task in tasks:
        executor = task.get("executorId")
        write = (task.get("taskMetrics") or {}).get("shuffleWriteMetrics") or {}
        if task.get("status") == "SUCCESS" and executor in eligible and write.get("bytesWritten", 0) > 0:
            completed[executor] += 1
    if completed:
        executor = min(completed, key=lambda key: (-completed[key], key))
        return executor, eligible[executor]
    return None


def kubectl(*args: str, stdin: str | None = None, check: bool = True) -> str:
    p = subprocess.run(["kubectl", "--context", CONTEXT, "-n", NAMESPACE, "--request-timeout=8s", *args],
                       input=stdin, capture_output=True, text=True, encoding="utf-8", timeout=12)
    if check and p.returncode:
        raise RuntimeError(f"kubectl {args[0]} failed: {p.stderr.strip()}")
    return p.stdout


def kube_json(*args: str) -> dict:
    return json.loads(kubectl(*args, "-o", "json"))


def spark_rest(driver: str, path: str) -> list:
    uri = f"/api/v1/namespaces/{NAMESPACE}/pods/{driver}:4040/proxy/api/v1/applications{path}"
    response = kubectl("get", "--raw", uri, check=False)
    # The pod can be Running while the Spark UI is starting or shutting down.
    try:
        data = json.loads(response)
    except json.JSONDecodeError:
        return []
    return data if isinstance(data, list) else []


def app_state(app: dict) -> str:
    return app.get("status", {}).get("applicationState", {}).get("state", "")


def utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def record(path: Path, kind: str, **details) -> None:
    with (path / "events.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps({"ts": utc(), "event": kind, **details}) + "\n")


def safe_nodes(driver: dict) -> set[str]:
    """Agent nodes whose loss removes executors only: not the driver's node and no cluster service pod."""
    system = kube_json("get", "pods", "-n", "kube-system")["items"]
    unsafe = {p["spec"].get("nodeName") for p in system
              if not any(o["kind"] == "DaemonSet" for o in p["metadata"].get("ownerReferences", []))}
    unsafe.add(driver["spec"].get("nodeName"))
    return {f"{NODE_PREFIX}{i}" for i in range(3)} - unsafe


def docker(action: str, node: str) -> None:
    if not node.startswith(NODE_PREFIX):
        raise RuntimeError(f"Refusing to {action} {node}: not an agent node of the cluster")
    p = subprocess.run(["docker", action, node], capture_output=True, text=True, timeout=120)
    if p.returncode:
        raise RuntimeError(f"docker {action} {node} failed: {p.stderr.strip()}")


def restore_node(node: str, path: Path) -> bool:
    """Start the stopped node again and wait until Kubernetes reports it Ready."""
    try:
        docker("start", node)
        record(path, "node_started", node=node)
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            state = kube_json("get", "node", node)
            if any(c["type"] == "Ready" and c["status"] == "True" for c in state["status"]["conditions"]):
                record(path, "node_ready", node=node)
                return True
            time.sleep(3)
    except (RuntimeError, subprocess.SubprocessError, OSError) as exc:
        record(path, "node_restore_error", node=node, message=str(exc))
    print(f"WARNING: node {node} is not Ready; run: docker start {node}", file=sys.stderr)
    return False


def inject(name: str, driver_name: str, api_path: str, progress: int, path: Path, mode: str = "f1",
           stopped: list | None = None) -> dict | None:
    for stage in qualified_stages(spark_rest(driver_name, f"{api_path}/stages"), progress):
        driver = kube_json("get", "pod", driver_name)
        pods = kube_json("get", "pods", "-l", f"{APP_LABEL}={name},spark-role=executor")["items"]
        eligible = eligible_executors(pods, driver, name)
        if len(eligible) != 3:
            return None
        initial = sorted(eligible)
        if mode == "f2":
            nodes = safe_nodes(driver)
            eligible = {k: v for k, v in eligible.items() if v["spec"].get("nodeName") in nodes}
            if not eligible:
                return None
        sid, attempt = stage["stageId"], stage["attemptId"]
        selected = pick_executor(spark_rest(driver_name, f"{api_path}/stages/{sid}/{attempt}/taskList?length=10000"),
                                 eligible)
        if selected is None:
            continue
        executor, pod = selected
        pod_name, uid = pod["metadata"]["name"], pod["metadata"]["uid"]
        latest = kube_json("get", "pod", pod_name)
        node = latest.get("spec", {}).get("nodeName", "")
        if latest["metadata"]["uid"] != uid or executor not in eligible_executors([latest], driver, name):
            continue
        # Recheck the stage and its attempt immediately before deleting the selected pod.
        current = qualified_stages(spark_rest(driver_name, f"{api_path}/stages"), progress)
        active = next((s for s in current if (s["stageId"], s["attemptId"]) == (sid, attempt)), None)
        if active is None:
            continue
        fault = {"stage": sid, "stage_attempt": attempt, "completed_tasks": active["numCompleteTasks"],
                 "stage_tasks": active["numTasks"], "executor": executor, "pod": pod_name, "pod_uid": uid,
                 "initial_executors": initial}
        if mode == "f2":
            fault["node"] = node
            fault["executors_on_node"] = sorted(p["metadata"]["labels"][EXECUTOR_LABEL] for p in pods
                                                if p.get("spec", {}).get("nodeName") == node)
        record(path, "fault_requested", **fault)
        # Never issue a second delete for this run if the first request has an uncertain outcome.
        started = time.monotonic()
        if mode == "f2":
            if stopped is not None:
                stopped.append(node)  # recorded before the call so that the node is restarted in every case
            docker("stop", node)
        else:
            kubectl("delete", "pod", pod_name, "--wait=false")
        record(path, "fault_accepted", **fault)
        return {**fault, "started": started, "loss_observed": False, "replacement_s": None}
    return None


def observe_recovery(driver: str, api_path: str, fault: dict, path: Path) -> None:
    executors = spark_rest(driver, f"{api_path}/allexecutors")
    if not fault["loss_observed"] and any(
        e["id"] == fault["executor"] and e.get("isActive") is False for e in executors
    ):
        fault["loss_observed"] = True
        record(path, "executor_lost", executor=fault["executor"])
    if fault["replacement_s"] is None and fault["loss_observed"]:
        replacement = next((e["id"] for e in executors if e.get("isActive") and e["id"] != "driver"
                            and e["id"] not in fault["initial_executors"]), None)
        if replacement is not None:
            fault["replacement_s"] = round(time.monotonic() - fault["started"], 2)
            record(path, "replacement_active", executor=replacement, after_s=fault["replacement_s"])


def save_driver_log(path: Path, driver: str) -> tuple[dict | None, bool]:
    log = kubectl("logs", driver, check=False)
    (path / "driver.log").write_text(log, encoding="utf-8")
    plans: dict[str, list[str]] = {"initial": [], "final": []}
    profiles = []
    result = None
    for line in log.splitlines():
        marker, _, entry = line.partition(" ")
        if marker == "BDSP_RESULT":
            result = json.loads(entry)
        elif marker == "BDSP_PLAN":
            row = json.loads(entry)
            plans[row["phase"]].append(row["line"])
        elif marker == "BDSP_STAGE":
            profiles.append(json.loads(entry))
    for phase, lines in plans.items():
        if lines:
            (path / f"plan-{phase}.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    if profiles:
        (path / "stages.json").write_text(json.dumps(profiles, indent=2) + "\n", encoding="utf-8")
    return result, bool(plans["initial"] and plans["final"] and profiles)


def preflight() -> None:
    if sys.platform != "linux" or kubectl("config", "current-context").strip() != CONTEXT:
        raise RuntimeError(f"Live execution requires WSL Debian in context {CONTEXT}")
    guard()
    if any(app_state(app) not in TERMINAL for app in kube_json("get", "sparkapplications")["items"]):
        raise RuntimeError("A SparkApplication is already active")


def verdict(workload: str, approx: bool, result: dict | None, reference: dict) -> tuple[bool, bool]:
    """Whether the result is correct, and whether it is identical to the W10 reference."""
    if not result:
        return False, False
    match = (result.get("result_rows") == reference["rows"]
             and result.get("fingerprint") == reference["fingerprint"])
    if workload == "wjoin":  # no W10 run; the reference is the gold table built by the same transformation
        return result.get("result_rows") == result.get("gold_rows"), False
    if approx:  # different values by design; the error against the exact counts must have been measured
        return result.get("result_rows") == reference["rows"] and bool(result.get("approx_error")), match
    return match, match


def run(mode: str, name: str, manifest: str, reference: dict, progress: int, timeout: int,
        workload: str = "wagg", approx: bool = False) -> int:
    preflight()
    path = OUT / name
    path.mkdir(parents=True)
    (path / "application.yaml").write_text(manifest, encoding="utf-8")
    record(path, "submit", app=name, mode=mode)
    kubectl("create", "-f", "-", stdin=manifest)
    print(f"Submitted {name}; artifacts: {path}", flush=True)
    driver = f"{name}-driver"
    started = time.monotonic()
    previous_poll = time.time()
    max_gap = 0.0
    fault = None
    api_path = ""
    stopped: list[str] = []
    restored = True
    try:
        while True:
            now = time.time()
            max_gap = max(max_gap, now - previous_poll)
            previous_poll = now
            app = kube_json("get", "sparkapplication", name)
            state = app_state(app)
            if state in TERMINAL:
                break
            if time.monotonic() - started >= timeout:
                state = "TIMEOUT"
                break
            if state == "RUNNING" and mode in ("f1", "f2") and max_gap <= MAX_SAMPLE_GAP_S:
                if not api_path:
                    applications = spark_rest(driver, "")
                    if len(applications) == 1:
                        api_path = "/" + quote(applications[0]["id"], safe="")
                if api_path and fault is None:
                    fault = inject(name, driver, api_path, progress, path, mode, stopped)
                elif api_path:
                    observe_recovery(driver, api_path, fault, path)
                    # The REST API disappears with the driver: keep the last view of all stage attempts.
                    stages = spark_rest(driver, f"{api_path}/stages")
                    if stages:
                        (path / "stages-live.json").write_text(json.dumps(stages, indent=2) + "\n",
                                                               encoding="utf-8")
            time.sleep(1.5)
    finally:
        if stopped:
            restored = restore_node(stopped[0], path)

    result, plans_saved = save_driver_log(path, driver)
    (path / "application-status.json").write_text(json.dumps(app.get("status", {}), indent=2) + "\n",
                                                 encoding="utf-8")
    correct, match = verdict(workload, approx, result, reference)
    valid = state == "COMPLETED" and correct and max_gap <= MAX_SAMPLE_GAP_S
    if mode in ("f1", "f2"):
        valid = valid and bool(fault and fault["loss_observed"]) and restored
    if mode == "explain":
        valid = valid and plans_saved
    if fault:
        fault.pop("started")
    summary = {
        "application": name, "mode": mode, "workload": workload, "state": state, "valid": valid,
        "node_restored": restored, "baseline": None if workload == "wjoin" else reference,
        "fingerprint_match": match, "max_poll_gap_s": round(max_gap, 2), "fault": fault, "result": result,
        "overhead_vs_w10_s": round(result["seconds"] - reference["median_s"], 2) if result and mode != "explain" else None,
    }
    (path / "result.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    record(path, "finished", state=state, valid=valid)
    if state == "TIMEOUT":
        kubectl("delete", "sparkapplication", name, "--wait=false")
    print(f"{name}: {state}; valid={valid}; fingerprint_match={match}", flush=True)
    return 0 if valid else 1


def wait_application(name: str, timeout: int, on_poll=None) -> str:
    started = time.monotonic()
    while True:
        state = app_state(kube_json("get", "sparkapplication", name))
        if state in TERMINAL:
            return state
        if time.monotonic() - started >= timeout:
            kubectl("delete", "sparkapplication", name, "--wait=false")
            return "TIMEOUT"
        if on_poll and state == "RUNNING":
            on_poll()
        time.sleep(1.5)


def wait_executors_gone(timeout: int = 180) -> None:
    deadline = time.monotonic() + timeout
    while kube_json("get", "pods", "-l", "spark-role=executor")["items"]:
        if time.monotonic() >= deadline:
            raise RuntimeError("Executor pods of the previous application are still present")
        time.sleep(3)


def write_stage(log: str, stages: list[dict], batches: int) -> dict | None:
    """An active Iceberg write stage after the requested number of batches has been committed."""
    if sum(line.startswith("BDSP_BATCH ") for line in log.splitlines()) < batches:
        return None
    return next((s for s in stages if s["status"] == "ACTIVE" and "overwritePartitions" in s.get("name", "")), None)


def table_consistency(tables: dict) -> dict[str, bool]:
    """A reader must see exactly the rows of the latest committed snapshot of every table."""
    return {name: t["rows"] == (t["snapshots"][-1]["total_records"] if t["snapshots"] else 0)
            for name, t in tables.items() if t is not None}


def run_f3(name: str, reference: dict, batches: int, timeout: int) -> int:
    preflight()
    path = OUT / name
    path.mkdir(parents=True)

    # 1. W-PARSE; delete the driver while a later batch is being written.
    app = f"{name}-write"
    (path / "application-write.yaml").write_text(parse_manifest(app), encoding="utf-8")
    kubectl("create", "-f", "-", stdin=parse_manifest(app))
    record(path, "submit", app=app, mode="f3")
    driver = f"{app}-driver"
    seen: dict = {"api": "", "fault": None, "stage_names": set()}

    def kill_when_writing():
        if seen["fault"]:
            return
        if not seen["api"]:
            applications = spark_rest(driver, "")
            if len(applications) != 1:
                return
            seen["api"] = "/" + quote(applications[0]["id"], safe="")
        log = kubectl("logs", driver, check=False)
        if log:  # the log is gone with the pod, so keep the latest copy
            (path / "driver-write.log").write_text(log, encoding="utf-8")
        stages = spark_rest(driver, f"{seen['api']}/stages")
        seen["stage_names"] |= {s.get("name", "") for s in stages if s["status"] == "ACTIVE"}
        stage = write_stage(log, stages, batches)
        if stage is None:
            return
        seen["fault"] = {"pod": driver, "stage": stage["stageId"], "stage_name": stage["name"],
                         "batches_committed": batches}
        record(path, "fault_requested", **seen["fault"])
        kubectl("delete", "pod", driver, "--grace-period=0", "--force")
        record(path, "fault_accepted", **seen["fault"])

    write_state = wait_application(app, timeout, kill_when_writing)
    record(path, "write_finished", state=write_state, active_stage_names=sorted(seen["stage_names"]))
    summary = {"application": name, "mode": "f3", "baseline": reference, "fault": seen["fault"],
               "write_state": write_state, "valid": False}
    if seen["fault"] and write_state != "COMPLETED":
        # 2. What a reader sees now.
        wait_executors_gone()
        app = f"{name}-inspect"
        kubectl("create", "-f", "-", stdin=parse_manifest(app, workload="inspect"))
        inspect_state = wait_application(app, timeout)
        inspected, _ = save_driver_log(path, f"{app}-driver")
        (path / "driver.log").replace(path / "driver-inspect.log")
        tables = (inspected or {}).get("tables", {})
        consistent = table_consistency(tables)
        record(path, "inspected", state=inspect_state, consistent=consistent)
        # 3. Re-run on top of the partial tables: dynamic partition overwrite must give the reference result.
        wait_executors_gone()
        app = f"{name}-rerun"
        kubectl("create", "-f", "-", stdin=parse_manifest(app, keep_tables=True))
        rerun_state = wait_application(app, timeout)
        result, _ = save_driver_log(path, f"{app}-driver")
        (path / "driver.log").replace(path / "driver-rerun.log")
        correct, match = verdict("parse", False, result, reference)
        summary.update({"inspect_state": inspect_state, "tables_after_fault": tables, "consistent": consistent,
                        "rerun_state": rerun_state, "result": result, "fingerprint_match": match,
                        "valid": bool(consistent) and all(consistent.values()) and rerun_state == "COMPLETED"
                        and correct})
    (path / "result.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    record(path, "finished", valid=summary["valid"])
    print(f"{name}: write {write_state}; fault={'yes' if seen['fault'] else 'no'}; valid={summary['valid']}",
          flush=True)
    return 0 if summary["valid"] else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("control", "f1", "f2", "f3", "explain"))
    parser.add_argument("--at-percent", type=int, choices=range(1, 100), metavar="1–99")
    parser.add_argument("--aqe", choices=("on", "off"))
    parser.add_argument("--workload", choices=("wagg", "wjoin"))
    parser.add_argument("--salt", type=int, default=0, metavar="N")
    parser.add_argument("--approx-rsd", type=float, default=0.0, metavar="R")
    parser.add_argument("--after-batches", type=int, choices=(1, 2, 3), help="f3: batches committed before the kill")
    parser.add_argument("--timeout", type=int, default=900, metavar="SECONDS")
    parser.add_argument("--execute", action="store_true", help="submit the workload in WSL; default prints YAML only")
    args = parser.parse_args()
    if args.timeout < 1:
        parser.error("--timeout must be positive")
    if args.mode not in ("f1", "f2") and args.at_percent is not None:
        parser.error("--at-percent applies only to f1 and f2")
    if args.mode != "f3" and args.after_batches is not None:
        parser.error("--after-batches applies only to f3")
    if args.mode != "explain" and (args.aqe or args.workload or args.salt or args.approx_rsd):
        parser.error("--aqe, --workload, --salt and --approx-rsd apply only to explain")
    workload = args.workload or "wagg"
    if args.salt < 0 or args.approx_rsd < 0 or args.salt and args.approx_rsd:
        parser.error("use one of --salt N or --approx-rsd R, with a positive value")
    if workload == "wjoin" and (args.salt or args.approx_rsd):
        parser.error("--salt and --approx-rsd apply only to wagg")
    progress = args.at_percent or 50
    batches = args.after_batches or 1
    reference = baseline(PARSE_CONFIG if args.mode == "f3" else W10_CONFIG)
    name = f"w11-{args.mode}-preview"
    if args.execute:
        timestamp = datetime.now(timezone.utc).strftime("%m%d-%H%M%S")
        name = f"w11-{args.mode}-{timestamp}-{uuid4().hex[:5]}"
    if args.mode == "f3":
        manifest = parse_manifest(f"{name}-write")
    else:
        manifest = make_manifest(args.mode, name, args.aqe or "on", workload, args.salt, args.approx_rsd)
    if not args.execute:
        print(f"# W10 reference: {reference['rows']} rows, fingerprint {reference['fingerprint']}, "
              f"median {reference['median_s']:.3f} s")
        if args.mode == "f1":
            print(f"# F1 requests one executor deletion after {progress}% of an active shuffle-map stage")
        if args.mode == "f2":
            print(f"# F2 stops one agent node after {progress}% of an active shuffle-map stage and starts it again")
        if args.mode == "f3":
            print(f"# F3 deletes the driver in a write after {batches} committed batch(es), inspects, then re-runs")
        print(manifest, end="")
        return 0
    try:
        if args.mode == "f3":
            return run_f3(name, reference, batches, args.timeout)
        return run(args.mode, name, manifest, reference, progress, args.timeout, workload, bool(args.approx_rsd))
    except (RuntimeError, subprocess.SubprocessError, OSError) as exc:
        path = OUT / name
        if path.is_dir():
            record(path, "error", message=str(exc))
        print(f"{name}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
