#!/usr/bin/env bash
# End-to-end run: cluster -> storage -> ingestion -> silver -> gold -> SQL serving -> dashboards.
# Every step is idempotent, so the script also works on an existing deployment.
#   DEMO_END=YYYY-MM-DD  last day to ingest and curate (default 2025-07-14: 14 days, 84 files, about 6.5 GB;
#                        2025-09-30 covers the full dataset). The start is fixed at 2025-07-01.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
export PATH="$HOME/.local/bin:$PATH"
cd "$ROOT"
START=2025-07-01
END="${DEMO_END:-2025-07-14}"
if [[ "$END" < 2025-07-13 || "$END" > 2025-09-30 ]]; then
  echo "DEMO_END must lie between 2025-07-13 (one full week) and 2025-09-30" >&2; exit 2
fi
OUT="experiments/demo/$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$OUT"

step() {  # name command...
  local name="$1"; shift
  local t0; t0=$(date +%s)
  echo "=== $name"
  local status=ok
  "$@" > "$OUT/$name.log" 2>&1 || status=failed
  local secs=$(( $(date +%s) - t0 ))
  printf '{"step": "%s", "status": "%s", "seconds": %d}\n' "$name" "$status" "$secs" >> "$OUT/steps.jsonl"
  echo "    $status in ${secs} s (log: $OUT/$name.log)"
  if [[ $status != ok ]]; then tail -30 "$OUT/$name.log"; exit 1; fi
}

step 01-cluster       bash scripts/cluster-up.sh
step 02-serving-down  bash scripts/serving-down.sh
step 03-storage       bash scripts/storage-up.sh
step 04-spark         bash scripts/spark-up.sh
step 05-ingest        bash scripts/run-ingest.sh "$START" "$END"
step 06-silver        bash scripts/run-spark-app.sh curate-silver --start "$START" --end "$END" --batch-days 2
step 07-check-silver  bash scripts/run-spark-app.sh check-silver --start "$START" --end "$END"
step 08-gold          bash scripts/run-spark-app.sh build-gold
step 09-check-gold    bash scripts/run-spark-app.sh check-gold
step 10-serve         bash scripts/serve.sh
echo "demo complete: http://localhost:8088/superset/dashboard/ecosystem-overview/ (user admin, password:"
echo "SUPERSET_ADMIN_PASSWORD in data/secrets/superset.env). Step timings: $OUT/steps.jsonl"
