# Scalability Experiments (E2 and E4)

## Environment and measurement

The platform ran in a k3d Kubernetes cluster with one server node and three agent nodes sharing one physical host. The cluster was assigned 12 CPUs and 12 GB RAM. Each Spark executor had 2 vCPU, 1,200 MiB Java heap and 1,100 MiB overhead. The Trino benchmark used two workers. Spark and Trino ran in separate phases. Results are medians of three repetitions and ranges show the observed minimum and maximum. Timing begins after Spark has registered its configured executors. Trino timing is measured at the client. The host OS page cache remained enabled.

W-PARSE reads gzip JSON and builds typed Iceberg tables in two-day batches. W-AGG computes weekly repository activity with exact distinct contributors and a growth z-score over four prior weeks. Trino Q2 ranks repositories by distinct human contributors. The Spark application was recreated for each run. A fingerprint was recorded for each result and matched across runs with the same input and workload.

## Data scale at fixed compute (E2)

Spark used three executors. The W-PARSE data-scale series used the `MEMORY_AND_DISK` Spark cache of the original benchmark image and ran without a separate warm-up because the largest run took approximately an hour. W-AGG and Trino Q2 each had a warm-up per configuration.

| Subset | Curated events | W-PARSE median s (min–max) | W-PARSE events/s (thousands) | W-AGG median s (min–max) | Trino Q2 median s (min–max) |
|---|---:|---:|---:|---:|---:|
| 1–11 Jul 2025 | 10,152,745 | 488.26 (460.87–506.23) | 20.8 | 26.39 (26.22–27.53) | 0.86 (0.80–1.15) |
| 1 Jul–23 Aug 2025 | 49,690,374 | 2,183.77 (2,142.46–2,316.11) | 22.8 | 59.33 (53.69–61.26) | 3.11 (3.08–3.67) |
| 1 Jul–30 Sep 2025 | 85,280,352 | 3,942.82 (3,738.60–4,008.88) | 21.6 | 88.88 (88.53–90.38) | 5.38 (5.28–5.80) |

The three-executor W-AGG median on the full dataset is 88.88 s here and 67.98 s in the scale-out series below. The two series ran in separate sessions on different days, and values are compared only within a series.

W-PARSE throughput uses raw counts of 10,152,745, 49,690,379 and 85,280,358 respectively. W-AGG and Q2 read from curated tables. The largest subset contains the full sampled dataset of 85.28 million events and 44.56 GB of compressed input.

| Subset | W-PARSE shuffle read / disk spill (GB) | W-PARSE peak executor JVM RSS (GB) | W-AGG shuffle read / disk spill (GB) | Q2 Trino physical input (MB) |
|---|---:|---:|---:|---:|
| 10.15 M | 4.54 / 0.72 | 2.12 | 0.42 / 0.00 | 46.70 |
| 49.69 M | 22.22 / 3.28 | 2.26 | 1.99 / 0.00 | 222.84 |
| 85.28 M | 38.05 / 5.52 | 2.28 | 3.42 / 0.00 | 378.58 |

- Increasing input by 8.40× increased W-PARSE median time by 8.08×, with roughly 21–23 thousand events/s. The shuffle and disk spill grew alongside input. The number of concurrent tasks was fixed. Spark replaced executors in two of the three largest runs after the container memory limit was exceeded. The affected runs had six and two failed tasks respectively, both completed, and both matched the unaffected run's fingerprint.
- The same increase in input raised W-AGG median time by 3.37× and shuffle read from 0.42 to 3.42 GB. Median disk spill was zero at every size. Fixed query costs occupy a larger share at the smallest scale, so these relative gains should be interpreted within the tested range.
- Trino Q2 median latency increased by approximately 6.2×. Physical bytes rose from 46.70 to 378.58 MB. The query preserves exact contributor counts by grouping first on repository and actor, then on repository.

A linear fit over the three median points gives slopes of 45.9 s, 0.832 s and 0.060 s per million curated events for W-PARSE, W-AGG and Trino Q2 respectively. The W-AGG intercept of approximately 18 s is consistent with a fixed workload cost within the observed range. These fits describe the three tested sizes.

## Point beyond 100 million events

A fourth size adds June 2025 to the analysis window, using the same sampling rule of six hours per day: 180 files, 14.10 GB compressed, 27,055,303 events and no duplicate event identifiers. These archives are stored outside the raw bucket and the ingestion manifest and are curated by the production job into the separate namespace `exp_june`. The analytical tables and dashboards do not include them. W-AGG and Trino Q2 read the two namespaces as one dataset. W-PARSE was not measured at this size.

Each engine ran both sizes in one session with interleaved repetitions: one warm-up and three measured runs, three Spark executors or two Trino workers.

| Period | Events | W-AGG median s (min–max) | W-AGG shuffle read (GB) | Q2 median s (min–max) | Q2 physical input (MB) |
|---|---:|---:|---:|---:|---:|
| 1 Jul–30 Sep 2025 | 85,280,352 | 81.43 (69.21–94.14) | 3.42 | 4.90 (4.58–5.06) | 378.58 |
| 1 Jun–30 Sep 2025 | 112,335,655 | 86.99 (79.64–104.02) | 4.55 | 5.64 (5.25–5.94) | 503.20 |

- Events increased by 1.32×. W-AGG shuffle read and Q2 physical input increased by 1.33×.
- Trino Q2 median latency increased by 1.15×, and the measured ranges of the two sizes do not overlap.
- W-AGG median time increased by 1.07×. The ranges overlap, so these runs do not resolve the size of the increase. W-AGG had no disk spill at either size.
- These values are compared only with each other. The same 85.28-million-event configurations measured 88.88 s (W-AGG) and 5.38 s (Q2) in the series above. A first W-AGG attempt, taken while the host was short of free memory, gave medians of 109.20 and 132.11 s and was repeated after a cluster restart.

## Scale-out at fixed data volume (E4)

The scale-out series varies the number of executors from one to three at two vCPU per executor. W-PARSE processes 48 gzip files and 7,382,525 events over 7–14 July 2025 in two-day batches. Each batch contains 12 input files. W-AGG processes the full dataset of 85,280,352 events. The experiment uses one warm-up and three measured repetitions per configuration. Each round alternates the executor counts in order, with one Spark application per measurement.

All E4 reruns use image `bdsp/spark:0.11`. W-PARSE uses `DISK_ONLY` for the flattened and cleaned intermediate data across all executor counts. The initial in-memory E4 configuration exhausted the Java heap with one executor during cache serialization. The original E2 series uses a different cache policy and input range. The first round was interrupted by low free disk space on the host, and the swap file was moved to another drive before it resumed. The harness records swap I/O for each completed measurement.

### Scale-out results

| Workload | Executors | Median s (min–max) | Speedup | Efficiency | Cluster CPU | Failed tasks |
|---|---:|---:|---:|---:|---:|---:|
| W-PARSE | 1 | 573.60 (548.20–742.89) | 1.00× | 100.0% | 23.6% | 0 |
| W-PARSE | 2 | 412.41 (380.33–416.98) | 1.39× | 69.5% | 39.1% | 0 |
| W-PARSE | 3 | 359.62 (310.33–499.74) | 1.60× | 53.2% | 51.5% | 0 |
| W-AGG | 1 | 115.72 (115.52–116.58) | 1.00× | 100.0% | 23.2% | 0 |
| W-AGG | 2 | 73.10 (71.43–73.26) | 1.58× | 79.2% | 44.7% | 0 |
| W-AGG | 3 | 67.98 (65.08–82.16) | 1.70× | 56.7% | 61.9% | 0 |

Speedup is the median time with one executor divided by the median at the indicated count. Efficiency is speedup divided by executor count. Cluster CPU is the median over the three measured runs. The figure shows medians with observed min–max ranges.

- W-PARSE median time fell from 412.41 s with two executors to 359.62 s with three, a 12.8% reduction. The three-executor measurements had the wider range.
- W-AGG median time fell from 73.10 s with two executors to 67.98 s with three, a 7.0% reduction. The measured ranges overlap for these two configurations.
- All configurations matched their workload's reference fingerprint. These measurements describe scale-out on one shared host, where storage, CPU and memory are shared across executors. The host ran on battery during two early measured runs after the series resumed; AC power was connected during round 2.

![Data scale and executor scale-out](figures/w10-scalability.png)
