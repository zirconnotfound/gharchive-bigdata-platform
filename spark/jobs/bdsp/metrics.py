"""Run metrics from the REST API of the running driver (stages and executors of this application)."""
from __future__ import annotations

import json
import time
import urllib.request

SUMS = ["numTasks", "numFailedTasks", "inputBytes", "inputRecords", "outputBytes", "shuffleReadBytes",
        "shuffleWriteBytes", "memoryBytesSpilled", "diskBytesSpilled", "executorRunTime", "executorCpuTime",
        "jvmGcTime"]


def wait_for_executors(spark, expected: int, timeout: int = 240) -> float:
    """Block until all executors are registered, so that pod start-up is not part of a measured run."""
    sc, t0 = spark.sparkContext, time.time()
    while sc._jsc.sc().getExecutorMemoryStatus().size() - 1 < expected:
        if time.time() - t0 > timeout:
            raise RuntimeError(f"fewer than {expected} executors after {timeout} s")
        time.sleep(1)
    return round(time.time() - t0, 1)


def _get(spark, path: str):
    sc = spark.sparkContext
    url = f"http://localhost:{sc.uiWebUrl.rsplit(':', 1)[1]}/api/v1/applications/{sc.applicationId}/{path}"
    with urllib.request.urlopen(url, timeout=60) as r:
        return json.load(r)


def stage_ids(spark) -> set[int]:
    return {s["stageId"] for s in _get(spark, "stages")}


def stage_profiles(spark, before: set[int]) -> list[dict]:
    """Per-attempt measurements for analysing the executed plan after timing."""
    profiles = []
    for stage in _get(spark, "stages"):
        if stage["stageId"] in before or stage["status"] not in ("COMPLETE", "FAILED"):
            continue
        sid, attempt = stage["stageId"], stage["attemptId"]
        profile = {key: stage.get(key) for key in (
            "stageId", "attemptId", "name", "status", "numTasks", "numFailedTasks",
            "shuffleReadBytes", "shuffleWriteBytes", "diskBytesSpilled",
        )}
        if stage["status"] == "COMPLETE" and stage.get("numCompleteTasks", 0):
            summary = _get(spark, f"stages/{sid}/{attempt}/taskSummary?quantiles=0.5,0.95,1.0")
            profile["task_ms_p50_p95_max"] = summary.get("executorRunTime")
            profile["shuffle_read_p50_p95_max"] = summary.get("shuffleReadMetrics", {}).get("readBytes")
        profiles.append(profile)
    return profiles


def collect(spark, before: set[int]) -> dict:
    """Totals over the stages created after `before`, task-time spread of the longest stage, executor peaks."""
    time.sleep(3)  # the status store is updated asynchronously by the listener bus
    stages = [s for s in _get(spark, "stages") if s["stageId"] not in before and s["status"] != "SKIPPED"]
    out = {k: sum(s.get(k, 0) for s in stages) for k in SUMS}
    out["stages"] = len(stages)
    out["failed_stages"] = sum(1 for s in stages if s["status"] == "FAILED")
    done = [s for s in stages if s["status"] == "COMPLETE"]
    if done:
        top = max(done, key=lambda s: s["executorRunTime"])
        q = _get(spark, f"stages/{top['stageId']}/{top['attemptId']}/taskSummary?quantiles=0.5,0.95,1.0")
        out["longest_stage"] = {"tasks": top["numTasks"], "run_ms": top["executorRunTime"],
                                "task_ms_p50_p95_max": q.get("executorRunTime"),
                                "shuffle_read_p50_p95_max": q.get("shuffleReadMetrics", {}).get("readBytes")}
    peaks = {"JVMHeapMemory": 0, "ProcessTreeJVMRSSMemory": 0, "ProcessTreePythonRSSMemory": 0}
    executors = _get(spark, "allexecutors")
    for e in executors:
        if e["id"] != "driver":
            for k in peaks:
                peaks[k] = max(peaks[k], e.get("peakMemoryMetrics", {}).get(k, 0))
    out["executors_seen"] = sum(1 for e in executors if e["id"] != "driver")
    out["executor_peak_bytes"] = peaks
    return out
