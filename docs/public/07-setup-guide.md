# Setup Guide

## 1. Prerequisites

| Item | Requirement |
|---|---|
| Host | Windows 11 with WSL2, ≥ 16 GB RAM, ≥ 12 logical CPUs, ≥ 80 GB free disk (about 90 GB at the peak of the storage-format experiments) |
| WSL distribution | Debian 13 with systemd enabled (`/etc/wsl.conf`: `[boot] systemd=true`) |
| WSL resources (`%UserProfile%\.wslconfig`) | `memory=12GB`, `processors=12`, `swap=16GB` |
| Network | HTTPS access to `data.gharchive.org`, Docker Hub, Maven Central, GitHub releases |

All commands below run inside the Debian distribution from the repository root.

**Quick start.** After sections 1 and 3, one command runs the whole flow from download to verified dashboards (section 11):

```bash
make demo
```

**Keeping the distribution running.** WSL terminates an idle distribution about 15 seconds after the last `wsl.exe` session ends, even when services are running. This stops the cluster. Keep one session open, for example a hidden `wsl.exe -d Debian -- sleep infinity` started from Windows. Alternatively, set `instanceIdleTimeout=-1` under `[general]` in `.wslconfig`.

## 2. Software versions

| Component | Version | Source |
|---|---|---|
| Docker Engine | 26.1.5 (Debian package `docker.io`) | Debian repository |
| k3d | 5.8.3 | GitHub release binary |
| k3s (node image) | v1.35.10+k3s1 | `rancher/k3s` |
| kubectl | v1.35.10 | dl.k8s.io |
| Helm | 3.22.1 | get.helm.sh |
| SeaweedFS | 4.53 | `chrislusf/seaweedfs` |
| PostgreSQL | 17 (alpine) | `postgres` |
| Apache Spark | 3.5.9 (Scala 2.12, Java 17, Python 3) | `apache/spark` |
| Apache Iceberg | 1.10.2 (Spark runtime, AWS bundle) | Maven Central |
| Hadoop AWS (S3A) | 3.3.4 with AWS SDK 1.12.262 | Maven Central |
| Spark Operator | Helm chart 2.1.1, image `docker.io/kubeflow/spark-operator:2.1.1` | kubeflow.github.io/spark-operator |
| Trino | 484 (image `trinodb/trino:484`) | Docker Hub |
| Python (downloader) | 3.12, boto3 1.40, psycopg 3.2 | `python:3.12-slim`, PyPI |
| Apache Superset | 6.1.0 with trino 0.340.0 and psycopg2-binary 2.9.10 | `apache/superset`, PyPI |
| Playwright (dashboard verification) | 1.55.0 with Chromium | PyPI |

## 3. Install tools in WSL

```bash
# as root: Docker Engine
sudo apt-get update && sudo apt-get install -y docker.io make
sudo systemctl enable --now docker && sudo usermod -aG docker "$USER"   # re-login afterwards

# as user: kubectl, k3d, helm into ~/.local/bin
mkdir -p ~/.local/bin && cd ~/.local/bin
curl -sLo kubectl https://dl.k8s.io/release/v1.35.10/bin/linux/amd64/kubectl
curl -sLo k3d https://github.com/k3d-io/k3d/releases/download/v5.8.3/k3d-linux-amd64
curl -sL https://get.helm.sh/helm-v3.22.1-linux-amd64.tar.gz | tar xz --strip-components=1 linux-amd64/helm
chmod +x kubectl k3d helm && export PATH=$HOME/.local/bin:$PATH
```

## 4. Create the cluster

```bash
bash scripts/cluster-up.sh
```

This creates the cluster `bdsp`:
- one server node labelled `role=stateful` and three agent nodes labelled `role=compute`;
- subnet `172.28.0.0/16`;
- Traefik, ServiceLB and the network-policy controller disabled.

The host directory `data/raw-store` is bind-mounted into the server node at `/mnt/raw-store`. The load balancer publishes these ports on the host:

| Host port | Service |
|---|---|
| 8333 | S3 |
| 8080 | Trino |
| 8088 | Superset |
| 18080 | Spark History Server |

Expected result: `kubectl get nodes` lists four nodes in state `Ready`.

## 5. Deploy storage

```bash
bash scripts/storage-up.sh
```

**Steps performed**
1. Generate credentials once into `data/secrets/` and create Kubernetes Secrets.
   - S3 identities with least privilege:

     | Identity | Permissions |
     |---|---|
     | `ingest` | write `gh-raw` |
     | `spark` | read `gh-raw`; read/write `gh-lake` and `spark-logs` |
     | `trino` | read/write `gh-lake` |
     | `admin` | all |

   - PostgreSQL databases `iceberg`, `ops` and `superset`, each with its own user.
2. Build the downloader image `bdsp/ingest:0.2` and load it into the nodes.
3. Deploy PostgreSQL and SeaweedFS:
   - master;
   - volume server `volume-raw` (disk tag `hdd`, host NTFS);
   - volume server `volume-lake` (disk tag `ssd`, 40 Gi persistent volume);
   - filer with S3 gateway.
   All are pinned to the server node.
4. Run the `storage-init` Job:
   - placement rules: everything on disk `ssd` except `/buckets/gh-raw/` on `hdd`;
   - bucket `gh-raw` with S3 Object Lock and default GOVERNANCE retention of 180 days;
   - buckets `gh-lake` and `spark-logs`.

Expected result: the job log lists the three buckets and the Object Lock configuration of `gh-raw`.

## 6. Ingest raw archives

```bash
bash scripts/run-ingest.sh                        # full window, 2025-07-01 to 2025-09-30
bash scripts/run-ingest.sh 2025-07-01 2025-07-14  # a shorter range
```

The script applies the two Jobs of `infra/k8s/ingest/ingest-jobs.yaml`, waits for them and fails unless every hour of the range is `stored` or `missing` at the source. The hour sample rotates relative to the first planned day, so shorter ranges start on 2025-07-01.

**Jobs**
- `ingest-plan` inserts the sampled hours of the range (552 for the full window, 6 hours per day) into the manifest table `ops.ingest_manifest`.
- `ingest-work` runs 16 worker pods. Each worker repeats these steps until no work remains:
  1. Claim one manifest row (`FOR UPDATE SKIP LOCKED`, 15-minute lease).
  2. Skip the file if it is already stored with a SHA-256 checksum.
  3. Download the archive and verify its length.
  4. Fully decompress it to validate gzip integrity and count events.
  5. Upload it to `s3://gh-raw/year=YYYY/month=MM/day=DD/YYYY-MM-DD-H.json.gz` with metadata (`sha256`, `events`, `source-url`).
  6. Verify the object with a HEAD request and record the result.

Rows are retried up to five times. Rows of a killed worker become claimable again when the lease expires. Both jobs can be re-applied safely.

**Progress query**

```bash
kubectl -n storage exec postgres-0 -- psql -U postgres -d ops -c \
  "select status, count(*), round(sum(bytes)/1e9,2) as gb, sum(events) from ingest_manifest group by 1"
```

## 7. Spark environment

```bash
bash scripts/spark-up.sh
kubectl apply -f spark/apps/smoke-test.yaml
kubectl -n spark logs smoke-test-driver | grep BDSP_RESULT
```

**What `spark-up.sh` does**
1. Builds `bdsp/spark:0.10`: Spark 3.5.9 plus Iceberg runtime, Iceberg AWS bundle, Hadoop AWS, the AWS SDK modules core, s3, kms, sts and dynamodb (the S3A exception translator references DynamoDB classes), and the PostgreSQL JDBC driver. Every rebuild uses a new tag, because re-importing an image under an existing tag does not update the reference held by the node runtime.
2. Loads the image into the three compute nodes only.
3. Installs the Spark Operator, which watches namespace `spark`.

**Smoke test.** The test reads one day of raw archives through S3A, writes an Iceberg table through the JDBC catalog, and reads it back.

**Platform configuration.** S3A endpoint, Iceberg catalog, adaptive query execution and event-log settings are stored in `/opt/bdsp/conf/bdsp-spark.conf` inside the image and applied when a job creates its Spark session. They are not placed in `spark-defaults.conf`: the operator submits applications with `--properties-file`, and Spark 3.5 then does not read `spark-defaults.conf`.

**Re-running an application.** Delete the SparkApplication and wait until its driver pod is gone before applying it again; otherwise the old driver pod blocks the new submission.

```bash
kubectl -n spark delete sparkapplication smoke-test --wait=true
kubectl -n spark wait --for=delete pod/smoke-test-driver --timeout=60s
```

**Result.**

| Check | Value |
|---|---|
| Raw lines read for 2025-07-01 (6 files) | 940,152 (equal to the manifest count) |
| Raw read and count, 2 executors × 2 cores | 10.5 s |
| Iceberg table write (`lake.ops.smoke_type_counts`) | 13.9 s |
| Iceberg table read-back | 1.5 s |

## 8. Build the silver and gold layers

```bash
make serving-down      # Trino and Superset release their memory
make silver            # raw -> silver (about 64 minutes for the full window)
make check-silver      # data-quality checks
make gold              # silver -> gold (about 13 minutes)
make check-gold        # reconciliation checks
```

Each target submits one SparkApplication with `scripts/run-spark-app.sh`, waits for it, prints the `BDSP_RESULT` JSON lines of the driver and fails unless the application completes. The two check jobs end with a non-zero status when a check fails. Run one Spark application at a time: the executors use most of the available memory. `make silver` and `make check-silver` accept `START=` and `END=`.

| Application | Expected result on the full dataset |
|---|---|
| `curate-silver` | 46 batches recorded in `lake.ops.dq_batches` |
| `check-silver` | 85,280,352 events; every family table reconciled; `ok: true` |
| `build-gold` | 15 tables, one record per table in `lake.ops.gold_runs` |
| `check-gold` | 28 checks passed, 0 failed |

**Incremental gold run.** Rebuild only the September partitions of the daily tables:

```bash
bash scripts/run-spark-app.sh build-gold --tables daily_type_activity,daily_activity,repo_daily_activity --start 2025-09-01 --end 2025-09-30
```

## 9. SQL serving with Trino

Stop Spark applications first: the processing and serving modes share the same memory.

```bash
make bench             # 1 coordinator + 2 workers, then the query catalog (results in experiments/w8/)
kubectl -n serving exec deploy/trino-coordinator -- trino --execute "select node_id, state from system.runtime.nodes"
```

Set `BENCH_OUT` to a new JSON Lines file and `BENCH_LABEL` to a run label to record another series separately.

Expected result: 3 active nodes; `select sum(events) from lake.gold.daily_activity` returns 85,280,352 on the full dataset; all catalog queries complete.

## 10. Dashboards

```bash
make serve             # Trino (1 worker), Superset, datasets, charts, dashboards, verification
```

**Steps performed**
1. Deploy Trino with one worker, which leaves memory for Superset.
2. Build `bdsp/superset:0.1`, load it into one compute node and deploy Superset. An init container migrates the metadata database and creates the `admin` user.
3. Run `superset/provision.py`: database connection, 13 datasets, 24 charts, 4 filters, 2 dashboards.
4. Run `scripts/dashboard-check.sh`: a headless browser loads both dashboards and saves screenshots to `experiments/w9/`. With fewer than 9 full weeks of data, charts without rows are accepted.

Dashboards: `http://localhost:8088`, user `admin`, password `SUPERSET_ADMIN_PASSWORD` in `data/secrets/superset.env`. The Trino and Superset endpoints use no encryption and Trino uses no authentication; both are intended for the local host only.

## 11. End-to-end run

```bash
make demo                           # 2025-07-01 to 2025-07-14: 84 archives, about 6.2 GB
make demo DEMO_END=2025-09-30       # the full dataset
```

The steps are: create or start the cluster, scale serving to zero, deploy storage, deploy the Spark operator, ingest, build silver, check silver, build gold, check gold, start serving and verify the dashboards. Each step writes a log, and `experiments/demo/<timestamp>/steps.jsonl` records status and duration. The run stops at the first failed step.

Every step is idempotent. On an existing deployment, stored archives are not downloaded again, the silver partitions of the range are rewritten, and the gold tables are rebuilt from all silver data.

**Measured run.** 14-day range on a deployment that already held the full dataset and the base images:

| Step | Duration (s) | Result |
|---|---|---|
| Cluster, scale serving to zero | 33 | — |
| Deploy storage | 13 | unchanged deployment |
| Build Spark image, deploy operator | 103 | — |
| Ingest | 11 | 84 of 84 hours already stored, nothing downloaded |
| Build silver | 726 | 12,852,284 events in 7 batches |
| Check silver | 82 | no failure |
| Build gold (all silver data) | 897 | 15 tables |
| Check gold | 102 | 28 of 28 checks passed |
| Serving and dashboard verification | 159 | all charts loaded |
| **Total** | **2,126 (≈ 35 min)** | |

After the run the silver table and the gold daily totals both hold 85,280,352 events, and eight catalog queries (Q1, Q3, Q4, S1, Q1-gold, Q2-gold, D1, D2) return results identical to those obtained before it. On a machine without data, the same command additionally pulls the base images and downloads the archives of the range.

## 12. Reproduce the W10 scale-out measurements

Use the full July–September dataset and the WSL resources in section 1. Each configuration runs one warm-up and three measured repetitions. Successful configuration and round pairs already present in the run log are skipped.

```bash
make serving-down
docker build -t bdsp/spark:0.11 -f images/spark/Dockerfile .
bash scripts/import-image.sh bdsp/spark:0.11
python3 -u scripts/exp_spark.py e4-parse-rerun e4-wagg-rerun
```

W-PARSE uses `DISK_ONLY` cache for all three executor counts in this series. The Spark run log is `experiments/w10/spark_runs.jsonl`. The following command renders the figures from the complete Spark and Trino W10 run logs.

```bash
docker run --rm --mount "type=bind,src=$(pwd -P),dst=/work" -w /work python:3.12-slim \
  sh -c 'pip install --no-cache-dir matplotlib==3.10.7 && python scripts/plot_w10.py'
```

## 13. Reproduce the W11 fault-injection and execution-plan runs

Use the full dataset. Without `--execute` every command only prints what it would submit. Run one scenario at a time.

```bash
make serving-down
docker build -t bdsp/spark:0.11 -f images/spark/Dockerfile . && bash scripts/import-image.sh bdsp/spark:0.11
docker build -t bdsp/spark:0.12 -f images/spark/Dockerfile . && bash scripts/import-image.sh bdsp/spark:0.12
python3 -u scripts/exp_w11.py control --execute        # W-AGG without a fault
python3 -u scripts/exp_w11.py f1 --execute             # delete an executor pod
python3 -u scripts/exp_w11.py f2 --execute             # stop an agent node and start it again
python3 -u scripts/exp_w11.py f3 --execute             # delete the driver during a write, inspect, re-run
python3 -u scripts/exp_w11_ingest.py --execute         # downloader loss, isolated object store
```

F2 stops only a node that hosts neither the driver nor a `kube-system` pod. If no executor runs on such a node, nothing is injected (`fault` is `null`) and the run must be repeated. For the accepted run the driver was pinned to one node by adding `kubernetes.io/hostname: k3d-bdsp-agent-1` to the driver `nodeSelector` in `spark/apps/exp-bench.template.yaml`, and the metrics-server pod was moved off `k3d-bdsp-agent-2`. If a run is interrupted while a node is stopped, start it with `docker start k3d-bdsp-agent-<n>`.

F4 runs on Trino with two workers:

```bash
TRINO_WORKERS=2 bash scripts/trino-up.sh
python3 -u scripts/exp_w11_trino.py --execute
make serving-down
```

Execution plans and stage statistics:

```bash
python3 -u scripts/exp_w11.py explain --aqe on --execute
python3 -u scripts/exp_w11.py explain --aqe off --execute
python3 -u scripts/exp_w11.py explain --workload wjoin --aqe on --execute
python3 -u scripts/exp_w11.py explain --workload wjoin --aqe off --execute
python3 -u scripts/exp_w11.py explain --salt 8 --execute
python3 -u scripts/exp_w11.py explain --approx-rsd 0.05 --execute
```

Each run writes its records to a new directory under `experiments/w11/`. The unit tests of the harnesses need no cluster: `python3 -m unittest discover -s scripts/tests`.

## 14. Stop and restart

```bash
make stop                           # stop the cluster; all data is kept
bash scripts/cluster-up.sh          # start it again
make serve                          # bring serving back
```
