# System Architecture

## 1. Requirements that drive the design

| Requirement | Design response |
|---|---|
| Distributed deployment on Kubernetes | All services and jobs run as Kubernetes workloads on a multi-node k3s cluster |
| Preserve original archives immutably | Raw storage tier with S3 Object Lock. Archives are stored byte-identical, with checksums |
| Heterogeneous, nested JSON | Spark parses with an explicit per-type schema. Common envelope and type-specific fields go to separate tables |
| Efficient columnar storage | Apache Iceberg tables with Parquet (zstd) data files, partitioned and sorted |
| Distributed aggregation over tens of millions of events | Spark on Kubernetes with a configurable executor count |
| Interactive SQL serving and dashboard | Trino reads Iceberg tables directly. Apache Superset queries Trino |
| Scalability and fault-recovery experiments | Executor count is configurable per job. Executor pods and nodes can be terminated individually |
| Zero licence cost | Open-source components only |

## 2. Logical data flow

```mermaid
flowchart LR
  GH[GH Archive<br/>hourly .json.gz] -->|HTTPS| DL[Downloader<br/>parallel Kubernetes Job]
  DL -->|PUT, checksum| RAW[(Raw tier<br/>SeaweedFS volume-raw<br/>bucket gh-raw)]
  DL -->|status rows| PG[(PostgreSQL<br/>manifest + Iceberg catalog<br/>+ Superset metadata)]
  RAW -->|S3A read| SP[Spark on Kubernetes<br/>driver + executors]
  SP -->|Iceberg commit| LAKE[(Lake tier<br/>SeaweedFS volume-lake<br/>bucket gh-lake)]
  SP <-->|catalog| PG
  LAKE --> TR[Trino<br/>coordinator + 2 workers]
  TR <-->|catalog| PG
  TR --> SS[Apache Superset<br/>dashboards]
  SP -.event logs.-> HS[Spark History Server]
```

**Processing stages**

| Stage | Input | Output | Unit of work | Idempotency |
|---|---|---|---|---|
| Ingest | sampling plan (list of hours) | raw objects + manifest rows | one hourly file | object is skipped if the manifest shows a verified checksum |
| Curate | raw objects of one or more days | `silver.*` tables | one day partition | overwrite of the affected day partitions in a single Iceberg commit |
| Aggregate | silver tables | `gold.*` tables | day / week partitions | daily tables: overwrite of the affected month partitions; derived tables: atomic replace |
| Serve | gold and silver tables | SQL results, dashboards | query | read-only |

## 3. Deployment topology

```mermaid
flowchart TB
  subgraph HOST[Host: Windows 11, 16 logical CPUs, 16 GB RAM]
    NTFS[(NTFS directory<br/>raw archive files)]
    subgraph VM[WSL2 VM: Debian, 12 vCPU, 12 GB RAM, Docker Engine]
      subgraph K3D[k3d cluster]
        S0[server-0<br/>control plane<br/>role=stateful<br/>SeaweedFS, PostgreSQL]
        A0[agent-0<br/>role=compute]
        A1[agent-1<br/>role=compute]
        A2[agent-2<br/>role=compute]
      end
    end
  end
  NTFS -. bind mount .- S0
```

| Node | Label | Workloads |
|---|---|---|
| server-0 | `role=stateful` | SeaweedFS master, filer/S3 gateway and both volume servers, PostgreSQL, Spark Operator, History Server |
| agent-0 … agent-2 | `role=compute` | Spark driver and executors, downloader pods, Trino, Superset |

Stateful services are pinned to the server node. Stopping any agent node therefore exercises compute recovery without losing storage.

**Namespaces:** `storage` (object stores, PostgreSQL), `ingest` (downloader jobs), `spark` (operator, applications, history server), `serving` (Trino, Superset).

**Storage tiers**

| Tier | Bucket | Content | Backing store | Rationale |
|---|---|---|---|---|
| Raw | `gh-raw` | 552 immutable archives, 44.6 GB | volume server `volume-raw` (disk tag `hdd`), data directory on host NTFS bind-mounted into the server node | Large, write-once, read sequentially by full-file scans. Deleting data frees host disk space immediately |
| Lake | `gh-lake`, `spark-logs` | Iceberg tables and Spark event logs, about 10 GB | volume server `volume-lake` (disk tag `ssd`), persistent volume inside the VM disk | Smaller and read selectively with many random reads, so it gains most from the faster VM-local disk |

Both tiers sit behind one S3 endpoint (the filer's S3 gateway). Placement is set per bucket path by a filer location rule that maps the bucket prefix to a disk tag.

Measured single-stream throughput with an 81 MB object:

| Tier | PUT | GET |
|---|---|---|
| Raw (host NTFS through the VM file-system bridge) | 61 MB/s | 200 MB/s |
| Lake (VM-local disk) | 170 MB/s | 580 MB/s |

**Raw immutability.** The `gh-raw` bucket is created with S3 Object Lock and a default GOVERNANCE retention of 180 days. Object versions cannot be deleted or replaced by ordinary credentials. A repeated write of the same key creates a new version and leaves the original intact.

## 4. Component choices

| Concern | Choice | Alternatives considered | Justification |
|---|---|---|---|
| Kubernetes distribution | k3s via k3d (1 server + 3 agents) | kind, minikube, single-node Docker Desktop Kubernetes | Lowest memory overhead. Real multi-node scheduling. Nodes can be stopped to inject failures. Images are loaded locally without a registry |
| Container runtime host | Docker Engine inside the WSL2 Debian VM | Docker Desktop | Fully open-source. One virtual disk. Host paths are mounted natively |
| Object storage | SeaweedFS (master, filer with S3 gateway, two volume servers) | MinIO, Garage, Ceph RGW | Open-source (Apache 2.0) with maintained container images. S3 API used by Hadoop S3A and Iceberg. Volume servers tagged by disk type let one namespace span two physical tiers. S3 Object Lock protects raw archives. MinIO no longer distributes community container images |
| Ingestion | Python downloader as a parallel Kubernetes Job with a work queue in PostgreSQL | Apache Airflow, Apache NiFi | Batch download of a fixed file list needs no scheduler service (an Airflow deployment needs 2–3 GB RAM). A parallel Job with leased work items gives parallelism, retries and per-pod failure isolation |
| Table format | Apache Iceberg | Delta Lake, Apache Hudi, plain Parquet | Native support in both Spark and Trino. Hidden partitioning and partition evolution. Atomic snapshot commits. Metadata tables expose file and partition statistics used in the experiments |
| Catalog | Iceberg JDBC catalog on PostgreSQL | Hive Metastore, REST catalog (Nessie, Polaris, Lakekeeper) | No additional JVM service. PostgreSQL also stores the ingestion manifest and dashboard metadata |
| Processing | Apache Spark 3.5 (PySpark, Spark SQL) on Kubernetes, managed by the Kubeflow Spark Operator | Apache Flink, Dask | Batch aggregation, explicit execution plans and Adaptive Query Execution are central to the analysis. Declarative `SparkApplication` manifests make runs reproducible |
| SQL serving | Trino | ClickHouse, Apache Druid, DuckDB | Queries Iceberg in place without a second copy of the data. Distributed execution with a coordinator/worker split |
| Dashboard | Apache Superset | Grafana, Metabase | Native Trino connector. SQL Lab for ad-hoc analysis. Analytical chart types (heatmaps, distributions, time series) |
| Job observability | Spark History Server, Kubernetes metrics-server | Prometheus + Grafana stack | Stage/task metrics come from Spark event logs. Node/pod CPU and memory come from metrics-server, at far lower resource cost than a full monitoring stack |

## 5. Processing design

**Parsing (raw → silver)**
- Each `.json.gz` file is one input split, because gzip is not splittable. About 80 MB compressed (≈ 600 MB JSON) becomes one task.
- Lines are parsed with an explicit schema: the envelope plus the union of the selected payload fields. Fields outside the schema are ignored, so source schema drift cannot fail the job.
- Rows are projected per event family immediately after parsing. Large nested objects and free text never enter a shuffle.
- Deduplication on `event_id` within the processed date range.
- Each day partition is written in a single Iceberg commit per table. Readers see either the previous snapshot or the new one, never a partial write.

**Aggregation (silver → gold)**
- Aggregations keyed on `repo_id` or `actor_id` cause wide shuffles. Activity is heavily skewed: in a sample day, 1 % of actors produced 45.6 % of events and one automation account produced 14.1 %.
- Adaptive Query Execution is enabled by default (partition coalescing, skew-join splitting). Its effect is evaluated against disabled AQE and against explicit key salting.

**Fault tolerance mechanisms**

| Failure | Mechanism |
|---|---|
| Executor pod lost | Spark reschedules the failed tasks. Lost shuffle output is recomputed from lineage. The Kubernetes scheduler starts a replacement executor |
| Agent node lost | As for an executor, for all executors on that node, detected after the 120 s heartbeat timeout. The remaining executors can finish the job before a replacement starts |
| Driver lost during write | Uncommitted data files are never referenced by table metadata. Commits are atomic per table, so tables of one batch can differ until a re-run overwrites the same partitions |
| Downloader pod lost | The Job controller starts a replacement pod. Expired leases return the work to the queue, and the checksum comparison skips files already stored |
| Trino worker lost | Running queries on that worker fail and are resubmitted. The coordinator excludes the dead worker |

## 6. Operating modes

Memory is limited to 12 GB. The cluster runs in one of two modes, and switching scales the relevant deployments to zero replicas.

| Mode | Running components |
|---|---|
| Processing | object stores, PostgreSQL, Spark Operator, Spark applications (driver + 3 executors of 2 vCPU, 1.4 GB heap and 0.9 GB overhead) |
| Serving | object stores, PostgreSQL, Trino (coordinator + 1 worker), Superset; query benchmarks use 2 workers without Superset |

## 7. Known limitations

- All Kubernetes nodes share one physical host. Scale-out measurements reflect parallelism across executors and pods, not across physical machines. Speedup is bounded by 12 vCPUs, shared memory bandwidth and one host disk.
- The raw tier is accessed through a host-to-VM file-system bridge with lower throughput than VM-local storage. Raw-scan throughput figures include this cost.
- The object stores run as single instances without erasure coding. Storage-level redundancy is outside the scope of the fault-tolerance experiments, which target compute failures.
