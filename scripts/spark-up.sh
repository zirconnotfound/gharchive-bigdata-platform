#!/usr/bin/env bash
# Build the Spark image, load it into compute nodes, install the Spark Operator. Idempotent.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
export PATH="$HOME/.local/bin:$PATH"
cd "$ROOT"
docker build -q -t bdsp/spark:0.10 -f images/spark/Dockerfile .
bash scripts/import-image.sh bdsp/spark:0.10
helm repo add spark-operator https://kubeflow.github.io/spark-operator >/dev/null 2>&1 || true
helm repo update spark-operator >/dev/null
helm upgrade --install spark-operator spark-operator/spark-operator --version 2.1.1 \
  --namespace spark --create-namespace -f infra/helm/spark-operator-values.yaml --wait --timeout 5m
kubectl -n spark get pods
