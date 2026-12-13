#!/usr/bin/env bash
# Deploy storage layer (PostgreSQL + SeaweedFS) and initialise buckets. Idempotent.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
export PATH="$HOME/.local/bin:$PATH"
cd "$ROOT"
bash scripts/gen-secrets.sh
docker build -q -t bdsp/ingest:0.2 -f images/ingest/Dockerfile .
for img in chrislusf/seaweedfs:4.53 postgres:17-alpine; do
  docker image inspect "$img" >/dev/null 2>&1 || docker pull -q "$img"
done
k3d image import -c bdsp bdsp/ingest:0.2 chrislusf/seaweedfs:4.53 postgres:17-alpine >/dev/null
kubectl apply -f infra/k8s/storage/postgres.yaml -f infra/k8s/storage/seaweedfs.yaml
kubectl -n storage rollout status statefulset/postgres --timeout=300s
kubectl -n storage rollout status statefulset/seaweedfs-master --timeout=300s
kubectl -n storage rollout status deployment/seaweedfs-volume-raw --timeout=300s
kubectl -n storage rollout status statefulset/seaweedfs-volume-lake --timeout=300s
kubectl -n storage rollout status statefulset/seaweedfs-filer --timeout=300s
kubectl -n storage delete job storage-init --ignore-not-found >/dev/null
kubectl apply -f infra/k8s/storage/storage-init-job.yaml
kubectl -n storage wait --for=condition=complete job/storage-init --timeout=300s
kubectl -n storage logs job/storage-init -c buckets
