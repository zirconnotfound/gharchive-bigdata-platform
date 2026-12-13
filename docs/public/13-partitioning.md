# Iceberg Partition Layout Experiment (E3)

On the 85,280,352 events of July–September 2025, partitioning by month and bucketing by repository reduced the latency of a single-repository history query from 1.14 s to 0.26 s. Day partitioning gave the lowest median latency for the full event-volume scan and the weekly Spark aggregation. The trade-off depends on the predicates and scan pattern of each workload.

## Data and method

The input consists of the curated GH Archive events from July to September 2025. Each Iceberg table contains the same event rows. Files are Parquet with Zstandard compression. The three regular layouts were sorted locally by event type and repository id. L1F used 24 slices and sorted each slice by day before writing one file per day in each slice. The partition-size coefficient of variation is the population standard deviation divided by the mean partition size.

Spark used three 2-vCPU executors. Trino 484 used two workers. Each result is the median of three measured repetitions. Trino queries and the Spark aggregate had one warm-up per configuration. Write runs were measured from prepared input and the L1F series was run after the regular layouts because the initial fanout writer ran out of Java heap. The rerun disabled fanout and retained the intended 24 files per day.

## File layout and write cost

| Layout | Partition transform | Data GB | Files / partitions | File size min / median / p95 (MB) | Files < 8 MiB | Partition size CV | Write median (s), min–max |
|---|---|---:|---:|---:|---:|---:|---:|
| L1 | Day | 2.234 | 92 / 92 | 19.56 / 25.21 / 26.52 | 0 | 0.082 | 221.32 (216.49–221.55) |
| L2 | Day and event type | 2.439 | 1,381 / 1,381 | 0.004 / 0.50 / 13.86 | 1,289 | 2.010 | 230.85 (227.66–235.37) |
| L3 | Month and 16 `repo_id` buckets | 2.056 | 48 / 48 | 41.69 / 42.62 / 44.44 | 0 | 0.018 | 211.02 (210.15–232.25) |
| L1F | Day, fragmented writes | 3.974 | 2,208 / 92 | 1.34 / 1.84 / 1.91 | 2,208 | 0.055 | 427.38 (417.79–438.58) |

L2 produced one file per occupied partition. Its median file was about 0.50 MB and 93% of files were smaller than 8 MiB. L1F had comparable partition sizes to L1 and much more fragmentation within each partition. The two metrics capture different costs.

## Query performance

Each Trino cell shows median seconds / median physical input MB. All layouts, including compacted L1F, returned the same fingerprint for each query. Physical input includes the scanned tables involved in a query. Q4 joins the experimental events layout with an unchanged pull-request table.

| Layout | Q1 daily volume | Q2 top contributors | Q3 one repository | Q4 PR merge metrics |
|---|---:|---:|---:|---:|
| L1 | 0.38 / 4.97 | 5.71 / 378.58 | 1.14 / 401.18 | 1.98 / 373.29 |
| L2 | 1.75 / 744.22 | 5.63 / 709.16 | 2.79 / 1,010.27 | 1.73 / 430.71 |
| L3 | 0.41 / 38.78 | 2.83 / 258.65 | 0.26 / 21.05 | 1.62 / 323.75 |
| L1F | 4.85 / 3,973.83 | 11.76 / 3,973.83 | 5.73 / 3,973.83 | 7.34 / 4,204.31 |
| L1F after compaction | 0.62 / 29.00 | 7.40 / 632.30 | 1.89 / 659.47 | 3.75 / 733.44 |

![File count and Trino repository lookup latency by Iceberg layout](figures/w10-partitioning.png)

- In `EXPLAIN ANALYZE`, the selective Q3 Iceberg scan for `repo_id = 41881900` used 3 scan splits on L3 and 92 on L1. Rows presented to the scan filter fell from 18.68 million to 0.76 million. One bucket per month is sufficient to cover the repository, and multiple repositories share that bucket.
- Event-type partitioning on L2 reduced Q4 rows read from 14.29 million to 12.37 million and lowered median latency from 1.98 s to 1.73 s. It read more physical bytes than L1. The fine-grained partitions offer predicate pruning and make less efficient files for broad scans such as Q1.
- Spark W-AGG medians were 101.81 s (L1), 111.22 s (L2) and 104.59 s (L3). Each run returned the same repository-week result fingerprint. L3 read fewer gateway bytes and still incurred 103.3 MB of median disk spill during aggregation.

## Compaction

Bin-packing L1F rewrote 2,208 files into 92 in 139.5 s and reduced the data footprint from 3.974 GB to 3.474 GB. Q1 latency fell from 4.85 s to 0.62 s and Q3 from 5.73 s to 1.89 s. The compacted layout still scanned 85.28 million rows for Q3, consistent with bin-packing the fragmented files without clustering records by repository.

Compacting L2 took 0.5 s and rewrote zero files. With one file per occupied day and event-type partition, the files cannot be merged within those partitions. In this dataset, the cost comes from the partition granularity itself. L1 remains the default for the daily ingestion and scans, and L3 demonstrates the gain possible for repository-focused serving.
