#!/usr/bin/env bash
# Import a local Docker image into selected k3d nodes only (default: compute agents), so large images are
# not duplicated on nodes that never run them (decision D-026).
# Usage: import-image.sh IMAGE [node ...]
set -euo pipefail
IMG="$1"; shift
NODES=("$@"); [[ ${#NODES[@]} -gt 0 ]] || NODES=(k3d-bdsp-agent-0 k3d-bdsp-agent-1 k3d-bdsp-agent-2)
REF="$IMG"; [[ "$REF" == */*/* || "$REF" == *.*/* ]] || REF="docker.io/$REF"
for n in "${NODES[@]}"; do
  # ctr import does not repoint an existing tag reliably: remove the old reference first.
  docker exec "$n" ctr -n k8s.io images rm "$REF" >/dev/null 2>&1 || true
  docker save "$IMG" | docker exec -i "$n" ctr -n k8s.io images import --digests - >/dev/null
  echo "imported $IMG into $n"
done
