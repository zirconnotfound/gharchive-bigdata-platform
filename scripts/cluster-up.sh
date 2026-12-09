#!/usr/bin/env bash
# Create the k3d cluster (idempotent). Run inside WSL Debian.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
export PATH="$HOME/.local/bin:$PATH"
RAW_STORE_DIR="$ROOT/data/raw-store"
mkdir -p "$RAW_STORE_DIR"

if k3d cluster list bdsp >/dev/null 2>&1; then
  echo "cluster bdsp exists; starting it"
  k3d cluster start bdsp
else
  CFG="$(mktemp --suffix=.yaml)"
  # Escape characters that are special in the sed replacement.
  esc=$(printf '%s' "$RAW_STORE_DIR" | sed 's/[&|\\]/\\&/g')
  sed "s|\${RAW_STORE_DIR}|$esc|" "$ROOT/infra/k3d/cluster.template.yaml" > "$CFG"
  k3d cluster create --config "$CFG"
  rm -f "$CFG"
fi
kubectl get nodes -L role
