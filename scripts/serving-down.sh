#!/usr/bin/env bash
# Free memory for Spark: scale Trino and Superset to zero (processing and serving modes share the same RAM).
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
for d in superset trino-worker trino-coordinator; do
  if kubectl -n serving get deploy "$d" >/dev/null 2>&1; then kubectl -n serving scale deploy "$d" --replicas=0; fi
done
kubectl -n serving wait --for=delete pod -l 'app in (trino,superset)' --timeout=180s >/dev/null 2>&1 || true
