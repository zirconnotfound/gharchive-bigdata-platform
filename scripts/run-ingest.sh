#!/usr/bin/env bash
# Register the sampled hours of a date range in the manifest and download the missing archives.
# Usage: run-ingest.sh [START END]
# Without arguments the dataset window 2025-06-01..2025-09-30 is ingested as two plans, 2025-06 and 2025-07..09.
# The sampled hours rotate from the first day of a plan, so a single plan over the window would select other files.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
export PATH="$HOME/.local/bin:$PATH"
cd "$ROOT"
if [[ -z "${1:-}" ]]; then
  bash scripts/run-ingest.sh 2025-06-01 2025-06-30
  exec bash scripts/run-ingest.sh 2025-07-01 2025-09-30
fi
START="$1"; END="${2:?END date required}"
YAML="$(mktemp --suffix=.yaml)"; trap 'rm -f "$YAML"' EXIT
sed -e "s|PLAN_START: \".*\"|PLAN_START: \"$START\"|" -e "s|PLAN_END: \".*\"|PLAN_END: \"$END\"|" \
  infra/k8s/ingest/ingest-jobs.yaml > "$YAML"
kubectl -n ingest delete job ingest-plan ingest-work --ignore-not-found >/dev/null
kubectl apply -f "$YAML" -l stage=plan >/dev/null
kubectl -n ingest wait --for=condition=complete job/ingest-plan --timeout=300s >/dev/null
kubectl -n ingest logs job/ingest-plan | head -1
kubectl apply -f "$YAML" -l stage=work >/dev/null
kubectl -n ingest wait --for=condition=complete job/ingest-work --timeout=4h >/dev/null

sql() { kubectl -n storage exec statefulset/postgres -- psql -U postgres -d ops -Atc "$1"; }
window="hour_utc >= '$START 00:00+00' AND hour_utc < timestamptz '$END 00:00+00' + interval '1 day'"
echo "status|files|bytes|events"
sql "SELECT status, count(*), sum(bytes), sum(events) FROM ingest_manifest WHERE $window GROUP BY status"
stored=$(sql "SELECT count(*) FROM ingest_manifest WHERE $window AND status = 'stored'")
open=$(sql "SELECT count(*) FROM ingest_manifest WHERE $window AND status NOT IN ('stored','missing')")
echo "stored=$stored not_stored=$open"
[[ "$stored" -gt 0 && "$open" -eq 0 ]]
