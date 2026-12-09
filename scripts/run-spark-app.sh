#!/usr/bin/env bash
# Submit a SparkApplication from spark/apps and wait for its result.
# Usage: run-spark-app.sh APP [job arguments...]     (arguments replace the ones in the manifest)
# Prints the BDSP_RESULT records of the driver; exit status 1 unless the application completes.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
export PATH="$HOME/.local/bin:$PATH"
cd "$ROOT"
APP="$1"; shift
YAML="$(mktemp --suffix=.yaml)"; trap 'rm -f "$YAML"' EXIT
if (( $# )); then
  args=$(printf '"%s", ' "$@")
  sed "s|^  arguments: .*|  arguments: [${args%, }]|" "spark/apps/$APP.yaml" > "$YAML"
else
  cp "spark/apps/$APP.yaml" "$YAML"
fi
# A previous driver pod with the same name must be gone before the new application is submitted.
kubectl -n spark delete sparkapplication "$APP" --ignore-not-found >/dev/null
kubectl -n spark wait --for=delete "pod/$APP-driver" --timeout=180s >/dev/null 2>&1 || true
kubectl apply -f "$YAML" >/dev/null
start=$(date +%s)
while :; do
  state=$(kubectl -n spark get sparkapplication "$APP" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)
  case "$state" in COMPLETED|FAILED|SUBMISSION_FAILED) break ;; esac
  if (( $(date +%s) - start > ${SPARK_TIMEOUT:-10800} )); then state=TIMEOUT; break; fi
  sleep 10
done
kubectl -n spark logs "$APP-driver" 2>/dev/null | grep '^BDSP_RESULT' || true
echo "$APP: $state after $(( $(date +%s) - start )) s"
if [[ "$state" != COMPLETED ]]; then
  kubectl -n spark logs "$APP-driver" --tail=40 2>/dev/null || true
  exit 1
fi
