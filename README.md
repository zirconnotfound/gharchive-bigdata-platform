# GH Archive Big Data Platform

Batch analytics on public GitHub events (GH Archive, 2025-07-01 to 2025-09-30, sampled hours) on Kubernetes (k3d):
downloader → S3 object store (SeaweedFS) → Apache Iceberg → Apache Spark → Trino → Apache Superset.

## Run

Requirements and tool installation: `docs/public/07-setup-guide.md`. Inside WSL/Linux, from this directory:

```bash
make demo          # end-to-end: cluster, ingestion, silver, gold, SQL serving, verified dashboards
make help          # individual steps
```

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
