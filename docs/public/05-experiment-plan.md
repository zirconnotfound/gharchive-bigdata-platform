# Experiment Plan

## 1. Common protocol

| Item | Rule |
|---|---|
| Environment | Kubernetes cluster (k3d: 1 server + 3 agent nodes) on one host, with 12 CPUs and 12 GB RAM assigned to the cluster |
| Executor unit | 2 vCPU and 2.3 GB memory per Spark executor (1.2 GB heap, 1.1 GB overhead) in experiment runs; the batch jobs that build the curated and aggregate tables use 1.4 GB heap and 0.9 GB overhead. Worker counts are expressed in executors; at most 3 executors fit the memory of the host together with the driver and the storage services |
| Isolation | Only the components needed by the experiment are running. Trino and Superset are scaled to zero during Spark experiments, and vice versa |
| Trino configuration | 1 coordinator (2 GiB) and 2 workers (3.25 GiB each), JVM heap 55 % of the container limit, 8 task worker threads per worker, query memory 1,200 MB per node, no spill to disk |
| Warm-up | One run per configuration before the measured runs, excluded from the results. The raw-to-curated data-scale series (E2, W-PARSE) has no warm-up run because one run takes up to more than an hour and reads its input from the raw tier |
| Repetitions | 3 measured runs per configuration, interleaved over the configurations of a series. The median is reported, with min–max as error bars. E5 and E6 record one accepted run per scenario or variant, so their durations are descriptive |
| Cache | Spark: new application per run, so there is no cross-run cache. Trino: query result caching disabled. The OS page cache is not flushed; this limitation applies equally to all configurations |
| Metrics source | Spark: REST API of the driver (stage and task metrics: duration, shuffle read/write, spill, GC time, executor memory peaks); timing starts after all executors are registered. Trino: statistics of the client protocol (wall time, CPU time, physical input bytes, splits). Bytes read from storage: network bytes sent by the S3 gateway during the run, measured the same way for both engines. Host: cluster-wide CPU utilisation and metrics-server node samples every 5 s. Storage: object-store listing and Iceberg metadata tables (`files`, `partitions`) |
| Validity | A run during which the host was suspended is discarded and repeated |
| Correctness | Every run records a result fingerprint (row count plus an order-independent hash of the output). Configurations are compared only when fingerprints match |
| Output | One JSON record per run: experiment, configuration, run number, metrics, fingerprint |

**Datasets.** The dataset is cut into subsets by date range. With about 0.92 M sampled events per day, the subsets are (SFULL is the July–September part; S112, the point beyond 100 million events, is the whole dataset):

| Subset | Date range | Events |
|---|---|---|
| S10 | 2025-07-01 → 2025-07-11 | 10,152,745 |
| S50 | 2025-07-01 → 2025-08-23 | 49,690,374 |
| SFULL | 2025-07-01 → 2025-09-30 | 85,280,352 |
| Week (E1) | 2025-07-07 → 2025-07-13 | 6,426,084 |

**Reference workloads**

| ID | Workload | Character |
|---|---|---|
| W-PARSE | Raw `.json.gz` → curated tables (parse, flatten, deduplicate, write) | CPU-bound decompression and parsing; non-splittable gzip inputs |
| W-AGG | Weekly repository activity with exact distinct contributors per repository and week, plus growth z-score against a trailing 4-week baseline | Wide shuffle on `repo_id`; skew from very active repositories |
| W-JOIN | Issue-to-pull-request linking: closing references in PR bodies and comments, joined to issue and pull-request metadata on (`repo_id`, number) | Shuffle join; skew from bot-generated repositories |
| Q1 | Events per day and type (full scan, 2 columns) | Projection-friendly |
| Q2 | Top-100 repositories by distinct human contributors in a date range. On Trino the distinct count is expressed as two aggregation levels and repository ids are returned without names; ids, counts and ranking equal those of the `COUNT(DISTINCT)` form | Filter, group by, distinct |
| Q3 | Full activity history of one repository | Highly selective point filter |
| Q4 | PR merge rate and median time-to-merge per week for organisation-owned repositories | Filter, join, aggregation |

## 2. Experiments

### E1 — Raw JSON vs columnar storage
- **Question:** How much do storage footprint, scan throughput and query latency change when moving from raw JSON to Parquet and Iceberg?
- **Configurations** (the same one-week subset, all stored on the same storage tier so that only the format differs):
  1. Raw `.json.gz` read with schema inference.
  2. Raw `.json.gz` read with an explicit schema.
  3. Uncompressed JSON, compared with configuration 2 on a two-day subset of 12 files (disk limit).
  4. Envelope plus full payload as JSON text in Parquet.
  5. Parquet (zstd), typed silver projection, one directory per day, no table format.
  6. Iceberg (Parquet zstd), typed silver projection.
  - In addition, configuration 2 reading the same archives from the raw tier, to quantify the effect of the storage device.
- **Workloads:** Q1, Q2, Q4 on Spark for all formats. Q1, Q2, Q4 on Trino for Parquet and Iceberg.
- **Metrics:** bytes on storage, bytes read, rows/s and MB/s scanned, latency, CPU time.
- **Expected effect:** Columnar formats read only the referenced columns, so Q1 should improve by more than an order of magnitude. Iceberg adds file-level statistics that allow pruning for Q3/Q4.

### E2 — Data scale
- **Question:** How do runtime and throughput scale with data volume?
- **Configurations:** S10, S50, SFULL at a fixed 3 executors. A point beyond 100 million events, S112 (SFULL plus June 2025, loaded for this experiment only), is compared with SFULL for W-AGG and Q2.
- **Workloads:** W-PARSE, W-AGG, Q2 (Trino).
- **Metrics:** runtime, events/s, shuffle bytes, spill bytes, peak executor memory.
- **Analysis:** Fit runtime against data volume. Departure from linear scaling is explained by shuffle growth, spill or skew.

### E3 — Partition layout
- **Question:** What do different partition layouts gain in pruning, and what do they cost in small files and imbalance?
- **Layouts** (identical data, all Iceberg):
  - L1 — `day(created_at)`.
  - L2 — `day(created_at), event_type`.
  - L3 — `month(created_at), bucket(16, repo_id)`.
  - L1F — layout L1 written as 24 unclustered slices, which models many small incremental writes. Each slice sorts its rows by day and writes one file per day.
- **Workloads:** Q1, Q2, Q3, Q4 on Trino (all layouts). W-AGG on Spark (L1, L2, L3).
- **Metrics:** data files and partitions, file-size distribution (min, median, p95, count < 8 MB), files/bytes scanned per query, latency, write time.
- **Analysis:** Pruning evidence from scan statistics and `EXPLAIN ANALYZE`. Small-file risk measured by file counts. Imbalance measured by partition-size coefficient of variation. Compaction (`rewrite_data_files`) on L1F, with before/after query latency, and on L2, to test whether compaction can remove small files that the partitioning itself creates.

### E4 — Scale-out
- **Question:** What speedup does adding executors give, and what limits it?
- **Configurations:** 1, 2 and 3 executors (2, 4 and 6 vCPU) on SFULL (W-AGG) and on the 8 days 2025-07-07 → 07-14, 48 archives (W-PARSE). W-PARSE processes batches of 12 archives, a multiple of the 2, 4 and 6 task slots.
- **Metrics:** runtime, speedup `T1/Tn`, efficiency `speedup/n`, CPU utilisation per node, task-time distribution.
- **Analysis:** Sources of sub-linear speedup, such as shuffle, the serial driver portion, the number of gzip files that cannot be split, and shared host disk and CPU.

### E5 — Fault tolerance
- **Question:** How does the system recover when a component fails during a running job, and are results still correct?
- **Scenarios:**
  - F1 — delete one executor pod while W-AGG is in its shuffle-map stage (about 50 % progress).
  - F2 — stop one Kubernetes agent node (container stop) during W-AGG.
  - F3 — kill the Spark driver during a W-PARSE write to Iceberg, then re-run.
  - F4 — delete a Trino worker during Q2.
  - F5 — kill a downloader pod during ingestion, then re-run the job.
- **Metrics:** total runtime against the no-failure baseline, failed or retried tasks, re-executed stages and recomputed shuffle output, time to replacement executor, result fingerprint, Iceberg snapshot history, object counts before and after re-run.
- **Expected effect:** F1/F2 recompute lost shuffle output from lineage and finish with an identical fingerprint. F3 leaves the table at the last committed snapshot, with no partial data visible. F4 fails the running query, which is then resubmitted. F5 has no duplicate objects after the re-run.

### E6 — Execution-plan analysis
- **Question:** What is the dominant cost of an expensive query, and how can it be mitigated?
- **Workloads:** W-AGG and W-JOIN.
- **Procedure:**
  1. Capture `EXPLAIN FORMATTED` and the Spark UI DAG and stage metrics.
  2. Identify exchanges (shuffles), join strategy and skewed partitions (max/median task duration and shuffle-read bytes).
  3. Compare AQE off with AQE on (coalescing and skew-join handling).
  4. Compare with key salting for the skewed aggregation.
  5. Compare exact distinct with `approx_count_distinct` (HyperLogLog), measuring error and runtime.
- **Metrics:** runtime, shuffle bytes, max/median task-time ratio, partition counts after AQE, relative error of approximate distinct counts.

## 3. Deliverable per experiment

Each experiment produces:
- the raw run log (JSON Lines);
- for E1–E4, charts (runtime/throughput vs the independent variable, with error bars);
- the execution-plan or UI evidence where relevant;
- a written interpretation linking the observed behaviour to the system mechanism.
