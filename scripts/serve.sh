#!/usr/bin/env bash
# Serving mode: Trino (1 worker), Superset, dashboards, and the headless-browser verification.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
export PATH="$HOME/.local/bin:$PATH"
cd "$ROOT"
TRINO_WORKERS=1 bash scripts/trino-up.sh
bash scripts/superset-up.sh
# Growth baselines, trajectories and the community index need several weeks; with a shorter period some charts
# are legitimately empty.
weeks=$(kubectl -n serving exec deploy/trino-coordinator -- trino --output-format=TSV \
  --execute "select count(*) from lake.gold.week_coverage where is_full_week" 2>/dev/null)
STRICT=$([[ "$weeks" -ge 9 ]] && echo 1 || echo 0) bash scripts/dashboard-check.sh
