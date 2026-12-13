# GH Archive Big Data Platform

IT4931 project, Hanoi University of Science and Technology. Student: Nguyễn Công Sơn (20230061).

Batch analytics on public GitHub events (GH Archive, 2025-06-01 to 2025-09-30, sampled hours) on Kubernetes (k3d):
downloader → S3 object store (SeaweedFS) → Apache Iceberg → Apache Spark → Trino → Apache Superset.

The steps below rebuild the whole system, including the data, from this repository.

## 1. Requirements

| Item | Requirement |
|---|---|
| Operating system | Linux (Debian 13) with systemd |
| Host | ≥ 16 GB RAM, ≥ 12 logical CPUs, ≥ 80 GB free disk |
| Resources for the cluster | 12 GB RAM, 12 CPUs, 16 GB swap |
| Network | HTTPS access to `data.gharchive.org`, Docker Hub, Maven Central, GitHub releases |

## 2. Install the tools

```bash
# Docker Engine and make
sudo apt-get update && sudo apt-get install -y docker.io make curl git
sudo systemctl enable --now docker && sudo usermod -aG docker "$USER"   # log in again afterwards

# kubectl, k3d and helm into ~/.local/bin
mkdir -p ~/.local/bin && cd ~/.local/bin
curl -sLo kubectl https://dl.k8s.io/release/v1.35.10/bin/linux/amd64/kubectl
curl -sLo k3d https://github.com/k3d-io/k3d/releases/download/v5.8.3/k3d-linux-amd64
curl -sL https://get.helm.sh/helm-v3.22.1-linux-amd64.tar.gz | tar xz --strip-components=1 linux-amd64/helm
chmod +x kubectl k3d helm && export PATH=$HOME/.local/bin:$PATH
cd -
```

## 3. Quick rebuild: 14 days of data

Clone the repository, then from its root:

```bash
make demo
```

The command creates the cluster, deploys storage and the Spark operator, downloads 84 hourly archives (1–14 July 2025, about 6.2 GB), builds and checks the curated (silver) and aggregate (gold) tables, starts Trino and Superset and verifies the dashboards. It takes about 36 minutes, plus the time to pull the container images. Every step is idempotent: after a failure, run the command again. Logs and step timings are written to `experiments/demo/<timestamp>/`.

With 14 days of data, four charts of the "Repositories and Community" dashboard have no rows, because they need more weeks.

## 4. Full dataset: June to September 2025

Run after section 3, on the same cluster:

```bash
make serving-down                        # free memory for Spark
bash scripts/run-ingest.sh               # 732 hourly archives, 58.66 GB
make silver check-silver gold check-gold # several hours in total with the download
make serve                               # Trino, Superset, dashboards
```

Reference durations on the development host: 146 minutes to download 552 of the files (limited by the source), 64 + 21 minutes to build silver, about 20 minutes to build gold.

Expected results: `check-silver` reports 112,335,655 events and `ok: true`; `check-gold` passes 28 of 28 checks.

## 5. Use

| What | How |
|---|---|
| Dashboards | `http://localhost:8088`, user `admin`, password `SUPERSET_ADMIN_PASSWORD` in `data/secrets/superset.env` |
| SQL query catalog | `kubectl -n serving exec -i deploy/trino-coordinator -- trino < trino/queries.sql` |
| Spark History Server | `make history`, then `http://localhost:18080` |
| Stop the cluster (data is kept) | `make stop` |
| Start it again | `make cluster`, then `make serve` |
| All targets | `make help` |

Passwords and access keys are generated on the first run under `data/secrets/`; none are stored in the repository. The Trino and Superset endpoints are intended for the local host only.

## 6. Troubleshooting

| Symptom | Action |
|---|---|
| Spark and Trino do not fit in memory together | Run `make serving-down` before a batch step and `make serve` afterwards |
| `kubectl logs` or `exec` reports `x509: certificate is valid for …` right after a restart | Wait up to 5 minutes for the node addresses to be updated, then retry |
| The download stops part way | Run the same command again; stored files are skipped |

Do not delete the cluster (`k3d cluster delete`) if the downloaded data must be kept: the object-store metadata and the catalog live in its volumes.

## Layout

| Path | Content |
|---|---|
| `infra/` | k3d configuration, Kubernetes manifests, Helm values |
| `images/` | Dockerfiles (Spark, downloader, Superset, dashboard check) |
| `ingestion/` | archive downloader |
| `spark/` | job code, platform configuration, SparkApplication manifests |
| `trino/` | query catalog |
| `superset/` | dashboard definitions and export |
| `scripts/` | deployment, run and verification scripts |
| `experiments/w10/` | run logs of the storage-format, partitioning and scalability experiments |
| `experiments/w11/` | run records of the fault-injection and execution-plan experiments |
| `docs/public/` | project documents |
| `docs/public/report/` | final report: PDF and LaTeX sources (Vietnamese) |
| `docs/public/slides/` | presentation slides: PDF and LaTeX source (Vietnamese) |

## Documents

| Topic | Documents in `docs/public/` |
|---|---|
| Problem, data and design | `01-problem-statement`, `02-dataset-report`, `03-architecture`, `04-data-model`, `15-event-schema` |
| Planning | `05-experiment-plan`, `06-capacity-estimate` |
| Build and use | `07-setup-guide`, `08-transformation-spec`, `09-analytics-spec`, `10-query-catalog`, `11-dashboard-guide`, `18-demo-script` |
| Experiments | `12-storage-format`, `13-partitioning`, `14-scalability`, `16-fault-tolerance`, `17-execution-plan-analysis` |
