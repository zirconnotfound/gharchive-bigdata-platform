# Spark Execution Plan Analysis (E6)

## Method

Spark used image `bdsp/spark:0.12`, three executors and 128 configured shuffle partitions. The workload read the full sampled period, 1 July–30 September 2025, from Iceberg. The harness captured Spark's formatted physical plan before and after materializing the query and recorded task profiles through Spark's stage API. Runtime includes query execution and fingerprint collection. Plan output, metric extraction and approximation error checks run outside that interval. Each row reports one execution. Shuffle volumes are decimal GB and task times use the executor run-time metric.

## W‑AGG and adaptive execution

W‑AGG groups activity by week and repository, computes exact distinct non-bot contributors, and calculates rolling growth scores partitioned by repository. Its main shuffle boundaries partition records for distinct contributor aggregation, weekly totals and the repository window. A final single-partition exchange reduces the fingerprint. Both AQE configurations returned 19,915,156 rows with fingerprint `19176192364411936467641`.

| AQE | Runtime (s) | Total tasks | Shuffle read (GB) | Disk spill (GB) | Downstream shuffle tasks |
|---|---:|---:|---:|---:|---|
| On | 98.746 | 151 | 3.422 | 0 | 26, 16, 16 |
| Off | 99.537 | 477 | 3.467 | 0 | 128, 128, 128 |

The adaptive plan contains three `AQEShuffleRead` coalescing operators. The first shuffle read stage handled 1.48 GB with 26 tasks when AQE was on and 128 when it was off. The per-task maximum-to-median shuffle read ratio was approximately 1.003 with AQE on and 1.008 with AQE off. The 92-task input stage had much greater duration spread. With AQE on its median was 1,909 ms and its maximum was 10,509 ms, a ratio of 5.51. The corresponding values with AQE off were 1,852 ms and 10,700 ms, a ratio of 5.78. These measurements place the strongest observed timing imbalance in the input stage. [AQE on plan](w11/w11-explain-1210-141701-b55c4/plan-final.txt) · [AQE on stages](w11/w11-explain-1210-141701-b55c4/stages.json) · [AQE off plan](w11/w11-explain-1210-141917-c7ab5/plan-final.txt) · [AQE off stages](w11/w11-explain-1210-141917-c7ab5/stages.json)

The underlying activity is concentrated. The top 1% of repositories account for 45.6% of events, and `github-actions[bot]` alone accounts for 17.03% of all events. W‑AGG excludes bot events from the contributor count while counting them in total activity. Attributing task duration to a particular repository or actor would require a separate per-key measurement. [Activity concentration](../docs/public/09-analytics-spec.md#6-q4--concentration-of-activity)

## W‑JOIN and adaptive execution

W‑JOIN reconstructs links from pull request bodies and comments, deduplicates them, and joins their issue and pull request metadata. Both plans use three left outer sort-merge joins. Two joins use `(repo_id, issue_number)` and the third uses `(repo_id, pr_number)`. With AQE on, the final plan coalesces several shuffle reads while retaining all three join strategies. The largest shuffle read stage handled about 140 MB in 7 tasks with AQE on and 142 MB in 128 tasks with AQE off. Its maximum-to-median read ratio was 1.001 and 1.017 respectively. [AQE on plan](w11/w11-explain-1210-142135-29bf1/plan-final.txt) · [AQE on stages](w11/w11-explain-1210-142135-29bf1/stages.json) · [AQE off plan](w11/w11-explain-1210-142246-c1e4d/plan-final.txt) · [AQE off stages](w11/w11-explain-1210-142246-c1e4d/stages.json)

| AQE | Runtime (s) | Total tasks | Shuffle read (GB) | Disk spill (GB) | Result rows |
|---|---:|---:|---:|---:|---:|
| On | 35.468 | 161 | 0.244 | 0 | 147,097 |
| Off | 37.850 | 527 | 0.249 | 0 | 147,097 |

Both results matched the gold table row count, and their normalized fingerprints were identical (`-2363944175344531482009`). The signature uses the presence of `issue_state` because tied latest timestamps can select different state strings. Across these plans, the observed AQE effect was coalescing. The final sort-merge joins had no skew-partition split markers. [AQE on result](w11/w11-explain-1210-142135-29bf1/result.json) · [AQE off result](w11/w11-explain-1210-142246-c1e4d/result.json)

## Exact counts with salting

The salted W‑AGG assigns each actor to one of eight salts within its weekly repository group. The plan aggregates each salt separately and then sums the disjoint exact contributor counts before computing the repository window. The result has the same 19,915,156 rows and exact fingerprint as unsalted W‑AGG. With AQE on, salting adds one stage, increases shuffle reads from 3.422 to 4.720 GB and increases tasks from 151 to 178. The salted run took 137.224 s compared with 98.746 s for the unsalted run. The additional aggregation and repartitioning were visible in the plan. The baseline's first shuffle read was already balanced in bytes. [Salted plan](w11/w11-explain-1210-142356-b4410/plan-final.txt) · [salted stages](w11/w11-explain-1210-142356-b4410/stages.json) · [salted result](w11/w11-explain-1210-142356-b4410/result.json)

## Approximate distinct contributors

The approximate run uses `approx_count_distinct` with relative standard deviation 0.05 and AQE on. It removed one shuffle stage, reduced the task count from 151 to 134 and reduced shuffle read from 3.422 to 2.322 GB. The aggregation stage spilled 1.077 GB to disk. The approximate run took 140.391 s, compared with 98.746 s for exact counting. The stage with spill took a median of 14.340 s per task. The corresponding first post-shuffle stage of the exact run had a 4.103 s median. [Approximate plan](w11/w11-explain-1210-142647-99950/plan-final.txt) · [approximate stages](w11/w11-explain-1210-142647-99950/stages.json)

| Accuracy measure | Observed value |
|---|---:|
| Weekly repository groups | 19,915,156 |
| Groups with a different contributor count | 9,704 (0.049%) |
| Exact and approximate totals over groups | 13,716,159 and 13,710,131 |
| Mean absolute relative error, groups with positive exact counts | 0.0123% |
| p99 and maximum absolute relative error, groups with positive exact counts | 0% and 50% |

The approximation kept the same group count and produced a different fingerprint because some counts and their downstream growth scores changed. The decrease in shuffle bytes coincided with more spill and longer runtime in this execution. The error distribution shows why the observed 0.0123% average should be read alongside individual group errors. [Approximate result](w11/w11-explain-1210-142647-99950/result.json)
