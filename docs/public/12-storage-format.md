# Storage Format Experiment (E1)

Typed Parquet reduced the storage footprint of the measured dataset from 3.104 GB of gzip JSON to 0.184 GB. On Spark, the same weekly event-volume query took 36.17 s on gzip JSON with an explicit schema, 10.12 s on typed Parquet and 9.64 s on Iceberg.

## Data and method

The one-week sample covers 7–13 July 2025 (42 GH Archive files, 6,426,084 events). The typed footprint includes the `events` and `pull_request_events` tables used by the workloads. The raw and payload-string formats retain more source fields, so the footprint comparison includes the effect of projection as well as encoding and compression. All weekly files were on the SSD-backed lake tier except the separately labeled raw-tier comparison. The uncompressed JSON comparison uses the same 12 input archives from 7–8 July (1,886,685 events) on the lake tier.

Spark ran with three 2-vCPU executors. Trino 484 ran with two workers. Each configuration had one warm-up and three measured repetitions. Spark timing starts once the application has its executors, and the reported time includes query computation and result collection. Trino time is measured at the client. Values are medians, and the figure shows the observed min–max. The OS page cache was left enabled. Comparisons use matching fingerprints within each engine, query and date range.

## Storage footprint

| Input | Period | Objects or data files | Size (GB) |
|---|---|---:|---:|
| Raw JSON gzip | 7 days | 42 | 3.104 |
| Parquet with full payload as JSON text | 7 days | 14 | 2.362 |
| Typed Parquet (Zstandard) | 7 days | 14 | 0.184 |
| Iceberg over typed Parquet (Zstandard) | 7 days | 14 | 0.188 |
| Raw JSON gzip | 2 days | 12 | 1.016 |
| Uncompressed JSON | 2 days | 12 | 7.523 |

The Iceberg figure includes 47,796 bytes of table metadata in this sample. Uncompressed JSON was 7.4× larger than the corresponding gzip objects. Keeping the payload as a string retained 76% of the weekly raw footprint.

## Spark results

Q1 counts events by day and type. Q2 ranks repositories by distinct human contributors. Q4 computes weekly merge rate and median time to merge for organization-owned repositories. S3 bytes are the bytes transmitted by the storage gateway during execution. Throughput is computed per run over the timed workload, then summarized by the median. MB and GB are decimal units.

| Input | Q1 (s) | Q2 (s) | Q4 (s) | Q1 S3 MB | Q1 S3 MB/s | Q1 events/s (thousands) |
|---|---:|---:|---:|---:|---:|---:|
| Gzip, inferred schema | 85.43 | 87.48 | 115.82 | 6,219.54 | 72.81 | 75.2 |
| Gzip, explicit schema | 36.17 | 39.89 | 50.78 | 3,109.72 | 85.97 | 177.7 |
| Gzip, explicit schema, raw tier | 37.20 | 40.72 | 53.13 | 3,109.74 | 83.59 | 172.7 |
| Payload as JSON text in Parquet | 10.29 | 15.71 | 38.20 | 60.83 | 5.90 | 624.3 |
| Typed Parquet | 10.12 | 15.68 | 14.88 | 1.38 | 0.14 | 634.8 |
| Iceberg | 9.64 | 15.49 | 12.55 | 2.18 | 0.23 | 666.4 |

For the two-day subset, gzip and uncompressed JSON took 18.80 and 19.93 s for Q1, 21.63 and 22.31 s for Q2, and 24.75 and 28.71 s for Q4. For Q1 the gzip scan transferred 1,018.50 MB versus 7,572.84 MB for uncompressed JSON.

![Spark weekly sample query latency and S3 bytes by format](figures/w10-storage-format.png)

## Trino results

| Query | Typed Parquet (s) | Iceberg (s) | Typed Parquet physical MB | Iceberg physical MB |
|---|---:|---:|---:|---:|
| Q1 | 0.36 | 0.22 | 13.01 | 0.38 |
| Q2 | 0.92 | 0.82 | 38.24 | 29.27 |
| Q4 | 0.93 | 0.73 | 32.68 | 28.49 |

The Trino Parquet input used the Hive connector over external Parquet tables. Iceberg used the Iceberg connector. Q2 uses two levels of aggregation on Trino and returns repository ids, contributor counts and event counts. Spark also returns repository names. The two engines are analyzed separately.

## Interpretation

- Inferring the wire schema caused an additional scan. Spark Q1 read approximately twice as many gateway bytes and took 2.36× as long as gzip with an explicit schema.
- Typed column projection reduced Spark Q1 gateway traffic from 3.110 GB to 1.38 MB on Parquet and 2.18 MB on Iceberg. Q1 latency improved by 3.6× and 3.8× respectively. At this scale Spark still spends time on planning, task scheduling and aggregation after scan volume falls.
- Keeping the payload as JSON text performed close to typed Parquet for Q1. Q4 had to access nested payload fields and took 38.20 s versus 14.88 s on typed Parquet. Its gateway traffic was 4.464 GB versus 14.09 MB.
- The same weekly gzip archives on the raw tier were about 3% slower for Q1 than on the lake tier. That comparison applies to this sample and cache protocol. Larger working sets may place different pressure on the storage tiers.
