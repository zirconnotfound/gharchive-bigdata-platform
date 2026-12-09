#!/usr/bin/env bash
# Generate credentials once into data/secrets (git-ignored) and (re)apply them as Kubernetes Secrets.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
export PATH="$HOME/.local/bin:$PATH"
SEC="$ROOT/data/secrets"
mkdir -p "$SEC"
rnd() { head -c 48 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c "$1"; }

gen_s3() {  # name -> access/secret key pair
  local f="$SEC/s3-$1.env"
  [[ -f "$f" ]] || printf 'ACCESS_KEY=%s\nSECRET_KEY=%s\n' "$(rnd 20)" "$(rnd 40)" > "$f"
}
for id in admin ingest spark trino; do gen_s3 "$id"; done
[[ -f "$SEC/postgres.env" ]] || printf 'POSTGRES_PASSWORD=%s\nICEBERG_PASSWORD=%s\nOPS_PASSWORD=%s\nSUPERSET_PASSWORD=%s\n' \
  "$(rnd 24)" "$(rnd 24)" "$(rnd 24)" "$(rnd 24)" > "$SEC/postgres.env"
[[ -f "$SEC/superset.env" ]] || printf 'SUPERSET_SECRET_KEY=%s
SUPERSET_ADMIN_PASSWORD=%s
' "$(rnd 48)" "$(rnd 20)" > "$SEC/superset.env"
chmod 600 "$SEC"/*.env

key() { grep "^$2=" "$SEC/$1.env" | cut -d= -f2-; }

# SeaweedFS S3 IAM: least privilege per client (raw bucket is read-only except for the downloader).
python3 - "$SEC" > "$SEC/s3-iam.json" <<'PY'
import json, sys, pathlib
sec = pathlib.Path(sys.argv[1])
def kv(n):
    d = dict(l.split("=", 1) for l in (sec / f"s3-{n}.env").read_text().split())
    return [{"accessKey": d["ACCESS_KEY"], "secretKey": d["SECRET_KEY"]}]
ids = [
    {"name": "admin",  "credentials": kv("admin"),  "actions": ["Admin", "Read", "List", "Tagging", "Write"]},
    {"name": "ingest", "credentials": kv("ingest"), "actions": ["Read:gh-raw", "List:gh-raw", "Write:gh-raw"]},
    {"name": "spark",  "credentials": kv("spark"),  "actions": ["Read:gh-raw", "List:gh-raw",
                                                                "Read:gh-lake", "List:gh-lake", "Write:gh-lake",
                                                                "Read:spark-logs", "List:spark-logs", "Write:spark-logs"]},
    {"name": "trino",  "credentials": kv("trino"),  "actions": ["Read:gh-lake", "List:gh-lake", "Write:gh-lake"]},
]
print(json.dumps({"identities": ids}, indent=1))
PY

apply_secret() { kubectl -n "$1" create secret generic "$2" "${@:3}" --dry-run=client -o yaml | kubectl apply -f - >/dev/null; }
for ns in storage ingest spark serving; do kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f - >/dev/null; done

apply_secret storage seaweedfs-s3-iam --from-file=s3.json="$SEC/s3-iam.json"
apply_secret storage s3-admin --from-literal=AWS_ACCESS_KEY_ID="$(key s3-admin ACCESS_KEY)" --from-literal=AWS_SECRET_ACCESS_KEY="$(key s3-admin SECRET_KEY)"
apply_secret storage postgres --from-env-file="$SEC/postgres.env"
apply_secret ingest s3-ingest --from-literal=AWS_ACCESS_KEY_ID="$(key s3-ingest ACCESS_KEY)" --from-literal=AWS_SECRET_ACCESS_KEY="$(key s3-ingest SECRET_KEY)"
apply_secret ingest ops-db --from-literal=OPS_PASSWORD="$(key postgres OPS_PASSWORD)"
apply_secret spark s3-spark --from-literal=AWS_ACCESS_KEY_ID="$(key s3-spark ACCESS_KEY)" --from-literal=AWS_SECRET_ACCESS_KEY="$(key s3-spark SECRET_KEY)"
apply_secret spark iceberg-db --from-literal=ICEBERG_PASSWORD="$(key postgres ICEBERG_PASSWORD)"
apply_secret serving s3-trino --from-literal=AWS_ACCESS_KEY_ID="$(key s3-trino ACCESS_KEY)" --from-literal=AWS_SECRET_ACCESS_KEY="$(key s3-trino SECRET_KEY)"
apply_secret serving iceberg-db --from-literal=ICEBERG_PASSWORD="$(key postgres ICEBERG_PASSWORD)"
apply_secret serving superset-db --from-literal=SUPERSET_PASSWORD="$(key postgres SUPERSET_PASSWORD)"
apply_secret serving superset-app --from-env-file="$SEC/superset.env"
echo "secrets applied"
