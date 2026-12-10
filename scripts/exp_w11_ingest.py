#!/usr/bin/env python3
"""W11 F5: interrupt the production downloader on a test archive and verify replay."""
from __future__ import annotations

import argparse
import json
import secrets
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from exp_w11 import CONTEXT, OUT, record

NAMESPACE = "ingest"
IMAGE = "bdsp/ingest:0.2"
LABEL = "w11-ingest-run"
LEASE_S = 60
DAY = "2025-07-07"

INSPECT = """
import hashlib
import json
import os
import sys
from datetime import date
from psycopg import sql
from gharchive_ingest import manifest, sampling, storage

conn = manifest.connect()
schema = sql.Identifier(os.environ['F5_SCHEMA'])
mode = sys.argv[1]
if mode == 'cleanup':
    conn.execute(sql.SQL('DROP SCHEMA IF EXISTS {} CASCADE').format(schema))
    raise SystemExit(0)

s3, bucket = storage.client(), storage.RAW_BUCKET
if mode == 'setup':
    conn.execute(sql.SQL('CREATE SCHEMA {}').format(schema))
    manifest.ensure_schema(conn)
    day = date.fromisoformat(sys.argv[2])
    manifest.add_hours(conn, [(ts, sampling.archive_url(ts), sampling.object_key(ts))
                              for ts in sampling.iter_sampled_hours(day, day, 1)], os.environ['F5_SCHEMA'])
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key='write-probe', Body=b'0' * (5 << 20))
    s3.delete_object(Bucket=bucket, Key='write-probe')
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={'Status': 'Enabled'})

fields = 'object_key', 'status', 'attempts', 'worker', 'lease_expired', 'bytes', 'sha256', 'events', 'last_error'
rows = [dict(zip(fields, row)) for row in conn.execute('''
    SELECT object_key, status, attempts, worker, COALESCE(lease_until <= now(), false), bytes, sha256, events, last_error
    FROM ingest_manifest ORDER BY hour_utc
''').fetchall()]
if mode == 'lease':
    print(json.dumps(rows[0]['lease_expired']))
    raise SystemExit(0)

versions = s3.list_object_versions(Bucket=bucket)
objects = [{field: v[field] for field in ('Key', 'VersionId', 'Size')} for v in versions.get('Versions', [])]
if mode == 'verify':
    for obj in objects:
        response = s3.get_object(Bucket=bucket, Key=obj['Key'], VersionId=obj['VersionId'])
        body = response['Body']
        try:
            digest = hashlib.sha256()
            for chunk in body.iter_chunks(1 << 20):
                digest.update(chunk)
        finally:
            body.close()
        obj['sha256'] = digest.hexdigest()
        obj['metadata'] = response['Metadata']
print(json.dumps({'manifest': rows, 'objects': objects, 'delete_markers': len(versions.get('DeleteMarkers', [])),
                  'versioning': s3.get_bucket_versioning(Bucket=bucket).get('Status'),
                  'production_rows': conn.execute('SELECT count(*) FROM public.ingest_manifest').fetchone()[0]}))
"""


def kubectl(*args: str, stdin: str | None = None, timeout: int = 30) -> str:
    command = ["kubectl", "--context", CONTEXT, "-n", NAMESPACE, *args]
    result = subprocess.run(command, input=stdin, text=True, capture_output=True, encoding="utf-8", timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"kubectl {args[0]} failed: {result.stderr.strip()}")
    return result.stdout


def resource(kind: str, name: str, run: str, **fields) -> dict:
    return {"apiVersion": "batch/v1" if kind == "Job" else "v1", "kind": kind,
            "metadata": {"name": name, "labels": {LABEL: run}}, **fields}


def create(data: dict) -> None:
    kubectl("create", "-f", "-", stdin=json.dumps(data))


def prepare(run: str, schema: str) -> dict:
    access, password = secrets.token_hex(10), secrets.token_urlsafe(30)
    config = {"identities": [{"name": "f5", "credentials": [{"accessKey": access, "secretKey": password}],
                              "actions": ["Admin", "Read", "List", "Write"]}]}
    create(resource("Secret", run, run, stringData={"s3.json": json.dumps(config),
                    "AWS_ACCESS_KEY_ID": access, "AWS_SECRET_ACCESS_KEY": password}))
    create(resource("Service", run, run, spec={"selector": {"app": run + "-store"},
                    "ports": [{"port": 8333, "targetPort": 8333}]}))
    store = resource("Pod", run + "-store", run, spec={"restartPolicy": "Never", "nodeSelector": {"role": "stateful"},
        "containers": [{"name": "seaweedfs", "image": "chrislusf/seaweedfs:4.53", "args": ["server", "-dir=/data", "-s3",
        "-ip=$(POD_IP)", "-ip.bind=0.0.0.0", "-s3.config=/iam/s3.json", "-volume.max=24", "-master.telemetry=false",
        "-master.volumeSizeLimitMB=128"],
        "env": [{"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}}],
        "readinessProbe": {"tcpSocket": {"port": 8333}, "periodSeconds": 2},
        "volumeMounts": [{"name": "store", "mountPath": "/data"}, {"name": "iam", "mountPath": "/iam"}],
    }], "volumes": [{"name": "store", "emptyDir": {}}, {"name": "iam", "secret": {"secretName": run}}]})
    store["metadata"]["labels"]["app"] = run + "-store"
    create(store)

    worker = {"name": "downloader", "image": IMAGE, "imagePullPolicy": "Never", "env": [
        {"name": "RAW_BUCKET", "value": run}, {"name": "S3_ENDPOINT", "value": f"http://{run}:8333"},
        {"name": "F5_SCHEMA", "value": schema}, {"name": "PGOPTIONS", "value": f"-c search_path={schema}"},
        {"name": "WORK_DIR", "value": "/work"},
        *[{"name": key, "valueFrom": {"secretKeyRef": {"name": run, "key": key}}}
          for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")],
    ], "envFrom": [{"secretRef": {"name": "ops-db"}}]}
    create(resource("Pod", run + "-inspect", run, spec={"restartPolicy": "Never", "nodeSelector": {"role": "compute"},
                    "containers": [{**worker, "command": ["sleep", "1800"]}]}))
    kubectl("wait", "--for=condition=Ready", "pod", "-l", f"{LABEL}={run}", "--timeout=120s", timeout=135)
    return worker


def inspect(run: str, mode: str):
    output = kubectl("exec", run + "-inspect", "--", "python", "-c", INSPECT, mode, DAY, timeout=100)
    return json.loads(output)


def create_job(name: str, run: str, worker: dict) -> None:
    container = {**worker, "args": ["work", "--lease-seconds", str(LEASE_S)],
                 "resources": {"requests": {"cpu": "100m", "memory": "96Mi"}, "limits": {"memory": "256Mi"}},
                 "volumeMounts": [{"name": "work", "mountPath": "/work"}]}
    spec = {"backoffLimit": 0, "template": {"metadata": {"labels": {LABEL: run}}, "spec": {
        "restartPolicy": "Never", "terminationGracePeriodSeconds": 0, "nodeSelector": {"role": "compute"},
        "containers": [container], "volumes": [{"name": "work", "emptyDir": {"sizeLimit": "1Gi"}}],
    }}}
    create(resource("Job", name, run, spec=spec))


def wait_download(job: str) -> tuple[str, int]:
    deadline = time.monotonic() + 100
    while time.monotonic() < deadline:
        pods = json.loads(kubectl("get", "pods", "-l", f"job-name={job}", "-o", "json"))["items"]
        for pod in pods:
            name, phase = pod["metadata"]["name"], pod["status"]["phase"]
            if phase in {"Succeeded", "Failed"}:
                raise RuntimeError(f"Downloader ended before injection: {kubectl('logs', name, '--tail=8').strip()}")
            if phase == "Running":
                code = "from pathlib import Path; print(max((p.stat().st_size for p in Path('/work').glob('tmp*/f.json.gz')), default=0))"
                size = int(kubectl("exec", name, "--", "python", "-c", code))
                if size:
                    return name, size
        time.sleep(1)
    raise RuntimeError("No partial archive was observed in the downloader's work directory")


def wait_job(name: str, path: Path) -> None:
    try:
        kubectl("wait", "--for=condition=Complete", f"job/{name}", "--timeout=180s", timeout=195)
    finally:
        (path / f"{name}.log").write_text(kubectl("logs", f"job/{name}", "--all-pods=true"), encoding="utf-8")


def verify(summary: dict) -> bool:
    initial, stopped, recovered, replayed = (summary[k] for k in ("initial", "interrupted", "recovered", "replayed"))
    if initial["objects"] or stopped["objects"] or len(recovered["objects"]) != 1 or len(recovered["manifest"]) != 1:
        return False
    row, obj = recovered["manifest"][0], recovered["objects"][0]
    return (len(stopped["manifest"]) == 1 and stopped["manifest"][0]["status"] == "downloading"
            and stopped["manifest"][0]["attempts"] == 1 and row["attempts"] == 2 and row["status"] == "stored"
            and row["worker"] != stopped["manifest"][0]["worker"] and row["object_key"] == obj["Key"]
            and obj["VersionId"] not in (None, "", "null")
            and obj["Size"] == row["bytes"] and 0 < summary["partial_bytes"] < row["bytes"]
            and obj["sha256"] == row["sha256"] == obj["metadata"]["sha256"]
            and row["events"] > 0 and str(row["events"]) == obj["metadata"]["events"]
            and all(r["versioning"] == "Enabled" and r["delete_markers"] == 0 for r in (initial, stopped, recovered, replayed))
            and recovered == replayed and initial["production_rows"] == recovered["production_rows"])


def experiment(run: str, schema: str, path: Path, summary: dict) -> None:
    worker = prepare(run, schema)
    summary["initial"] = inspect(run, "setup")
    create_job(run, run, worker)
    victim, size = wait_download(run)
    summary["partial_bytes"] = size
    summary["fault"] = {"pod": victim, "partial_bytes": size}
    record(path, "fault_requested", **summary["fault"])
    kubectl("patch", "job", run, "--type=merge", "-p", '{"spec":{"suspend":true}}')
    kubectl("wait", "--for=delete", f"pod/{victim}", "--timeout=45s", timeout=50)
    summary["interrupted"] = inspect(run, "status")
    record(path, "fault_observed", **summary["fault"])
    if summary["interrupted"]["objects"] or summary["interrupted"]["manifest"][0]["status"] != "downloading":
        raise RuntimeError("The download completed before the worker was stopped")

    deadline = time.monotonic() + LEASE_S + 10
    while not inspect(run, "lease"):
        if time.monotonic() >= deadline:
            raise RuntimeError("The interrupted worker's lease did not expire")
        time.sleep(2)
    record(path, "lease_expired")
    recovery = run + "-recover"
    create_job(recovery, run, worker)
    wait_job(recovery, path)
    summary["recovered"] = inspect(run, "verify")
    if not summary["recovered"]["objects"] or summary["recovered"]["manifest"][0]["status"] != "stored":
        error = summary["recovered"]["manifest"][0]["last_error"]
        raise RuntimeError(f"The recovery job did not store the archive: {error}")
    record(path, "worker_recovered")
    replay = run + "-replay"
    create_job(replay, run, worker)
    wait_job(replay, path)
    summary["replayed"] = inspect(run, "verify")
    summary["valid"] = verify(summary)


def cleanup(run: str) -> list[str]:
    selector = f"{LABEL}={run}"
    errors = []
    try:
        kubectl("delete", "job", "-l", selector, "--cascade=foreground", "--ignore-not-found", "--timeout=40s", timeout=45)
        inspector = json.loads(kubectl("get", "pod", run + "-inspect", "--ignore-not-found", "-o", "json") or "{}")
        if inspector.get("status", {}).get("phase") == "Running":
            kubectl("exec", run + "-inspect", "--", "python", "-c", INSPECT, "cleanup")
    except (RuntimeError, OSError, subprocess.SubprocessError) as exc:
        errors.append(str(exc))
    try:
        kubectl("delete", "pod,service,secret", "-l", selector, "--ignore-not-found", "--timeout=40s", timeout=45)
    except (RuntimeError, OSError, subprocess.SubprocessError) as exc:
        errors.append(str(exc))
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    if not args.execute:
        print(f"Use one GH Archive file from {DAY}, a private versioned SeaweedFS bucket and an isolated manifest schema.")
        print("Stop the active downloader by suspending its Job, then start a fresh Job after lease expiry and replay once more.")
        return 0
    if sys.platform != "linux" or kubectl("config", "current-context").strip() != CONTEXT:
        raise RuntimeError(f"Live execution requires WSL Debian in context {CONTEXT}")
    token = uuid4().hex[:8]
    run = f"w11-f5-{datetime.now(timezone.utc).strftime('%m%d-%H%M%S')}-{token}"
    path = OUT / run
    path.mkdir(parents=True)
    summary = {"application": run, "mode": "f5", "valid": False}
    print(f"Started {run}; artifacts: {path}", flush=True)
    try:
        experiment(run, f"w11_f5_{token}", path, summary)
    except (RuntimeError, OSError, subprocess.SubprocessError) as exc:
        summary["error"] = str(exc)
        record(path, "error", message=str(exc))
    finally:
        errors = cleanup(run)
        if errors:
            summary["cleanup_errors"] = errors
        (path / "result.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        record(path, "finished", valid=summary["valid"])
    messages = [f"{run}: valid={summary['valid']}"]
    messages += [summary["error"]] if "error" in summary else []
    print("\n".join(messages + errors), flush=True)
    return 0 if summary["valid"] and not errors else 1


if __name__ == "__main__":
    sys.exit(main())
