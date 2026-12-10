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
| `experiments/w10/` | recorded inputs for the W10 figures and the Trino reference benchmark |
| `experiments/` | [W11 fault tolerance](experiments/fault-tolerance.md) and [Spark execution plan analysis](experiments/execution-plan-analysis.md) |
| `docs/public/` | project documents |

Experiment and profiling scripts write additional results locally under `experiments/` and `explore/output/`.
