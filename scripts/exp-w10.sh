#!/usr/bin/env bash
# All W10 experiments in order, unattended. Restartable: finished runs are skipped, finished one-off steps leave a
# marker in experiments/w10/.done/. Short experiments run first, the long W-PARSE series last.
# Usage: bash scripts/exp-w10.sh      (needs the cluster, silver data and the Spark image: scripts/spark-up.sh)
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
export PATH="$HOME/.local/bin:$PATH"
cd "$ROOT"
OUT=experiments/w10
mkdir -p "$OUT/.done"
log() { echo "$(date '+%F %T') $*"; }
once() {  # name command...  -> run the command unless its marker exists
  local name="$1"; shift
  if [[ -f "$OUT/.done/$name" ]]; then log "skip $name"; return; fi
  log "step $name"; "$@"; touch "$OUT/.done/$name"
}
spark_app() { bash scripts/run-spark-app.sh "$@" | tee -a "$OUT/$1.log"; }
spark_mode() {
  bash scripts/serving-down.sh
  if kubectl -n spark get deploy spark-history >/dev/null 2>&1; then
    kubectl -n spark scale deploy/spark-history --replicas=0 >/dev/null
  fi
}
trino_mode() {
  # The finished experiment application is removed so that no Spark pod keeps memory.
  kubectl -n spark delete sparkapplication exp-bench --ignore-not-found >/dev/null
  kubectl -n serving scale deploy/superset --replicas=0 >/dev/null 2>&1 || true
  # Restart so that catalog changes are loaded and no earlier query leaves state behind.
  kubectl -n serving scale deploy/trino-coordinator deploy/trino-worker --replicas=0 >/dev/null 2>&1 || true
  kubectl -n serving wait --for=delete pod -l app=trino --timeout=180s >/dev/null 2>&1 || true
  TRINO_WORKERS=2 bash scripts/trino-up.sh >/dev/null
  # Wait until both workers have registered with the coordinator.
  for _ in $(seq 60); do
    n=$(kubectl -n serving exec deploy/trino-coordinator -- trino --output-format TSV \
          --execute 'select count(*) from system.runtime.nodes' 2>/dev/null || echo 0)
    [[ "$n" == 3 ]] && return; sleep 5
  done
  log "Trino did not reach 3 nodes"; return 1
}

spark_mode
once prepare spark_app exp-prepare
log "E1 Spark";   python3 -u scripts/exp_spark.py e1
log "E2/E4 wagg"; python3 -u scripts/exp_spark.py e2-wagg e4-wagg
log "E3 write";   python3 -u scripts/exp_spark.py e3-write
log "E3 wagg";    python3 -u scripts/exp_spark.py e3-wagg

trino_mode
log "Trino E1-E3"; python3 -u scripts/exp_trino.py e1 e2 e3

spark_mode
once compact spark_app maintenance compact --table exp.events_l1f
once compact-l2 spark_app maintenance compact --table exp.events_l2

trino_mode
log "Trino E3 compacted"; python3 -u scripts/exp_trino.py e3-compacted

spark_mode
log "E4 parse"; python3 -u scripts/exp_spark.py e4-parse
log "E2 parse"; python3 -u scripts/exp_spark.py e2-parse
log "W10 runs finished"
