#!/usr/bin/env bash
# Dev loop: copy spark/jobs into the spark-dev pod and run a job in local mode (no image rebuild).
# Usage: bash scripts/spark-dev-run.sh curate_silver.py --start 2025-07-01 --end 2025-07-01
set -euo pipefail
cd "$(dirname "$0")/.."
JOB="$1"; shift
kubectl -n spark exec spark-dev -- rm -rf /work/jobs
kubectl -n spark cp spark/jobs spark-dev:/work/jobs >/dev/null
kubectl -n spark exec spark-dev -- /opt/spark/bin/spark-submit --master 'local[4]' \
  --driver-memory 3g --conf spark.sql.shuffle.partitions=16 --conf spark.eventLog.enabled=false \
  "/work/jobs/$JOB" "$@"
