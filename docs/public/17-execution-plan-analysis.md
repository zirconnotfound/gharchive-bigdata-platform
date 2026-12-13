# Spark Execution Plan Analysis (E6)

Two expensive queries were analysed: the weekly repository activity aggregation (W-AGG) and the issue-to-pull-request linking join (W-JOIN). The dominant cost of W-AGG is the chain of shuffles needed for exact distinct counting and the repository window. Adaptive Query Execution reduced the number of tasks without changing the runtime materially. Salting and approximate counting both increased the runtime in the measured runs.

## 1. Method

Spark 3.5.9 ran with three 2-vCPU executors and 128 configured shuffle partitions on the curated tables for 1 July – 30 September 2025 (85,280,352 events). The formatted physical plan was captured before and after the query was materialised, and per-stage task statistics were read from the driver REST API. Runtime includes query execution and fingerprint collection; plan output, metric extraction and the error check run outside that interval. **Each variant is a single run.** Shuffle volumes are decimal GB or MB; task times are executor run time.

| Variant | Runtime (s) | Stages | Tasks | Shuffle read (GB) | Disk spill (GB) | Result rows |
|---|---:|---:|---:|---:|---:|---:|
| W-AGG, AQE on | 98.7 | 5 | 151 | 3.422 | 0 | 19,915,156 |
| W-AGG, AQE off | 99.5 | 5 | 477 | 3.467 | 0 | 19,915,156 |
| W-AGG, salt 8, AQE on | 137.2 | 6 | 178 | 4.720 | 0 | 19,915,156 |
| W-AGG, approximate distinct, AQE on | 140.4 | 4 | 134 | 2.322 | 1.077 | 19,915,156 |
| W-JOIN, AQE on | 35.5 | 9 | 161 | 0.244 | 0 | 147,097 |
| W-JOIN, AQE off | 37.9 | 9 | 527 | 0.249 | 0 | 147,097 |

## 2. W-AGG

### 2.1 Plan

W-AGG groups activity by week and repository, counts distinct non-bot contributors exactly and computes rolling growth scores partitioned by repository. The final adaptive plan, read from the scan upwards, is:

```text
BatchScan lake.silver.events          6 columns, date filter
  Project, Sort, SortAggregate
Exchange                              distinct pre-aggregation   (2.7 GiB, 33.6 M rows)
  AQEShuffleRead, Sort, SortAggregate
Exchange                              totals per week and repository (1.9 GiB, 24.5 M rows)
  AQEShuffleRead, Sort, SortAggregate
Exchange                              repartition by repository  (1.9 GiB, 19.9 M rows)
  AQEShuffleRead, Sort
  Window, Window                      4-week baseline and z-score
  HashAggregate                       result fingerprint
Exchange (single partition)
HashAggregate
```

The sizes are the statistics that Spark records for each shuffle stage. Three exchanges carry about 20–34 million rows each. They exist because exact distinct counting needs the rows of one key in one place, and the window needs all weeks of one repository together. The sort-based aggregates add a sort before each aggregation.

### 2.2 Skew

| Stage (AQE on) | Tasks | Shuffle read | Task time median / max (s) | Bytes max / median |
|---|---:|---:|---|---:|
| Scan and first aggregation | 92 | — | 1.9 / 10.5 | — |
| First shuffle read | 26 | 1.48 GB | 4.1 / 6.2 | 1.003 |
| Second shuffle read | 16 | 1.03 GB | 5.8 / 7.2 | 1.002 |
| Window | 16 | 0.91 GB | 4.0 / 6.1 | 1.004 |

Shuffle partitions are balanced in bytes. The largest spread of task time is in the input stage, where the maximum is 5.5 times the median with AQE on and 5.8 times with AQE off.

Activity itself is concentrated: over the period the top 1 % of repositories account for 45.6 % of events and one automation account for 17.03 %. This concentration did not produce a skewed shuffle partition at 128 configured partitions. Attributing task time to particular repositories or accounts would need a per-key measurement, which was not made.

### 2.3 Adaptive Query Execution

With AQE on, three `AQEShuffleRead` operators coalesced the 128 shuffle partitions to 26, 16 and 16, and the task count fell from 477 to 151. Shuffle read and runtime were nearly the same. The adaptive skew handling did not split any partition, which is consistent with the balanced partition sizes.

## 3. W-JOIN

W-JOIN extracts closing references from pull-request bodies and comments, deduplicates them and attaches issue and pull-request metadata. The final plan has three left outer sort-merge joins:

```text
Union (references from pull-request bodies and from comments)
  ObjectHashAggregate                  one row per link
SortMergeJoin LeftOuter  (repo_id, issue_number)  <- issue metadata
SortMergeJoin LeftOuter  (repo_id, issue_number)  <- pull-request metadata
SortMergeJoin LeftOuter  (repo_id, pr_number)     <- source pull request
```

| | AQE on | AQE off |
|---|---:|---:|
| Largest shuffle read stage | 139.6 MB in 7 tasks | 141.7 MB in 128 tasks |
| Bytes max / median in that stage | 1.001 | 1.017 |
| Join strategy | sort-merge | sort-merge |

AQE coalesced the shuffle reads and kept the join strategy. No join input was marked as split for skew. Both runs returned 147,097 rows, equal to the table stored at the time of the measurement, with identical fingerprints. The fingerprint records only whether the issue state is present, because events with the same latest timestamp can supply different state strings.

## 4. Key salting

The salted form assigns each actor to one of eight salts inside its week and repository group, aggregates every salt separately and adds the disjoint exact counts. The result is identical to the unsalted one (same rows and fingerprint).

Salting added one stage, raised shuffle read from 3.422 to 4.720 GB and tasks from 151 to 178, and the run took 137.2 s against 98.7 s. The baseline partitions were already balanced, so there was no skew for salting to remove; the first shuffle read of the salted run was less even (maximum / median 1.25).

## 5. Approximate distinct counting

`approx_count_distinct` with a target relative standard deviation of 0.05 removed one shuffle stage and reduced shuffle read from 3.422 to 2.322 GB. The first aggregation after the shuffle spilled 1.077 GB to disk, its median task time was 14.3 s against 4.1 s in the exact run, and the run took 140.4 s against 98.7 s.

| Accuracy measure | Value |
|---|---:|
| Week and repository groups | 19,915,156 |
| Groups with a different contributor count | 9,704 (0.049 %) |
| Sum over groups, exact / approximate | 13,716,159 / 13,710,131 |
| Mean absolute relative error, groups with a positive exact count | 0.0123 % |
| 99th percentile / maximum of that error | 0 % / 50 % |

Most groups are small and counted exactly, so the mean error is low while a few groups differ widely. The sketch state per group is larger than the exact state of a group with very few contributors, which is consistent with the observed spill; this explanation was not tested separately.

## 6. Conclusions

- The cost of W-AGG lies in three large shuffles and the sorts around them, not in skewed partitions.
- AQE is useful here to avoid many small tasks. It gave no clear runtime gain at this size.
- These runs give no reason to replace exact counting without salting: neither alternative was faster, and approximation also changes some results.
- Runtimes come from single runs on a shared host, where repeated runs of one configuration have varied widely. Differences of a few seconds are not significant; the larger differences of salting and approximation are reported as observed and not as measured speed ratios.
