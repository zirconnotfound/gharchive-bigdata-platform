#!/usr/bin/env bash
# Deploy Trino into namespace "serving" (images imported into the compute nodes only). Idempotent.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
export PATH="$HOME/.local/bin:$PATH"
cd "$ROOT"
IMG=trinodb/trino:484
docker image inspect "$IMG" >/dev/null 2>&1 || docker pull -q "$IMG"
for n in k3d-bdsp-agent-0 k3d-bdsp-agent-1 k3d-bdsp-agent-2; do
  docker exec "$n" crictl inspecti -q "docker.io/$IMG" >/dev/null 2>&1 || bash scripts/import-image.sh "$IMG" "$n"
done
kubectl apply -f infra/k8s/serving/trino.yaml
kubectl -n serving scale deploy/trino-coordinator --replicas=1
# TRINO_WORKERS=1 leaves memory for Superset (dashboard mode); the query benchmark uses 2.
kubectl -n serving scale deploy/trino-worker --replicas="${TRINO_WORKERS:-2}"
kubectl -n serving rollout status deploy/trino-coordinator --timeout=300s
kubectl -n serving rollout status deploy/trino-worker --timeout=300s
kubectl -n serving get pods -o wide
