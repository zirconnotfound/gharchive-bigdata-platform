#!/usr/bin/env bash
# Deploy the Spark History Server (needs the Spark image on the compute nodes: scripts/spark-up.sh).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
export PATH="$HOME/.local/bin:$PATH"
cd "$ROOT"
kubectl apply -f infra/k8s/observability/history-server.yaml
kubectl -n spark scale deploy/spark-history --replicas=1
kubectl -n spark rollout status deploy/spark-history --timeout=420s
echo "Spark History Server: http://localhost:18080"
