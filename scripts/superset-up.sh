#!/usr/bin/env bash
# Deploy Superset and create the data source, datasets, charts and dashboards. Idempotent. Trino must be running.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
export PATH="$HOME/.local/bin:$PATH"
cd "$ROOT"
bash scripts/gen-secrets.sh
IMG=bdsp/superset:0.1
NODE=k3d-bdsp-agent-2
docker image inspect "$IMG" >/dev/null 2>&1 || docker build -q -t "$IMG" images/superset
docker exec "$NODE" crictl inspecti -q "docker.io/$IMG" >/dev/null 2>&1 || bash scripts/import-image.sh "$IMG" "$NODE"
kubectl apply -f infra/k8s/serving/superset.yaml
kubectl -n serving scale deploy/superset --replicas=1
kubectl -n serving rollout status deploy/superset --timeout=600s
python3 superset/provision.py
