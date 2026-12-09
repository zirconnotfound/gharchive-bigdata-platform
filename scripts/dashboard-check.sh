#!/usr/bin/env bash
# Verify the dashboards in a headless browser; screenshots and a JSON report go to experiments/w9/.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$ROOT"
docker build -q -t bdsp/dashcheck:0.1 -f images/dashcheck/Dockerfile . >/dev/null
mkdir -p experiments/w9
docker run --rm --network host --memory 1500m -e STRICT="${STRICT:-1}" -e OUT_DIR -v "$ROOT:/work" bdsp/dashcheck:0.1
