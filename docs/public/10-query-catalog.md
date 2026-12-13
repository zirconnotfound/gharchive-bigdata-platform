# Query Catalog and SQL Serving

## 1. Serving layer

| Item | Value |
|---|---|
| Engine | Trino 484: 1 coordinator and 2 workers, one pod per compute node |
| Catalog | `lake`, Iceberg connector with the JDBC catalog on PostgreSQL (the catalog written by Spark) |
| Storage access | native S3 client against the S3 gateway, path-style |
| Coordinator memory | container limit 2 GiB |
| Worker memory | container limit 3.25 GiB, JVM heap 55% of the limit |
| Worker concurrency | 8 task worker threads per worker |
| Query memory | 1,200 MB per node, 2,400 MB per query |
| Endpoint | `http://localhost:8080` on the host (NodePort 30880) |

## 2. Queries

| Id | Purpose |
|---|---|
| Q1 | Events per day and type (full scan, 2 columns) |
| Q2 | Top 100 repositories by distinct human contributors in August |
| Q3 | Full activity history of one repository (selective point filter) |
| Q4 | Weekly PR merge rate and median time to merge, organisation-owned repositories (filter, join, window) |
| S1 | Large scan: commits, pushers and repositories per week from 70.7 M push events |
| S2 | Large scan: exact distinct actors and repositories per month (112 M rows), one aggregation per key |
| S2-approx | Same as S2 with approximate distinct counts (HyperLogLog) |
| A1 | Top 20 repositories by stars with weekly momentum (silver: rank first, then aggregate the 20) |
| A1-gold | Same result as A1 from gold.repo_weekly_growth |
| Q1-gold | Same result as Q1 from gold.daily_type_activity |
| Q2-gold | Same ranking basis as Q2 from gold.repo_community_monthly (repositories with >= 5 contributors) |
| D1 | Dashboard: daily activity and contributors |
| D2 | Dashboard: growth watch list of the latest week |

`Q` queries are the reference queries used for storage-format and partitioning comparisons, `S` queries scan the large silver tables, `A` queries are analytical, `D` queries feed the dashboard, and the `-gold` variants answer a question from the aggregate tables.

## 3. Measurement protocol

For each query one warm-up run is discarded, then 3 runs are measured. Latency is client wall-clock time over the Trino HTTP protocol. Rows read, bytes read and peak memory are Trino query statistics. Each run records a fingerprint of the sorted result with floating-point values rounded to 6 decimals; all queries return the same fingerprint in all 3 runs. No Spark application runs during measurement.

## 4. Results

These results use the Trino configuration in section 1. Each query returned the same fingerprint in its three runs; A1 and A1-gold, and Q1 and Q1-gold, return identical results. The latencies come from one session; the storage-format, partitioning and scalability experiments were separate sessions, so absolute values are comparable only within one series.

| Query | Median (s) | Range (s) | Rows read | Data read (MB) | Peak memory (MB) | Result rows |
|---|---:|---:|---:|---:|---:|---:|
| Q1 | 1.52 | 1.13–1.58 | 112,335,655 | 6.6 | 12 | 1,831 |
| Q2 | 7.77 | 7.67–9.41 | 24,540,000 | 382.7 | 1,311 | 100 |
| Q3 | 2.03 | 2.02–2.34 | 24,560,000 | 533.7 | 51 | 1,114 |
| Q4 | 3.53 | 3.37–3.79 | 18,890,662 | 496.8 | 226 | 19 |
| S1 | 2.62 | 2.50–2.89 | 70,720,972 | 459.0 | 115 | 19 |
| S2 | 15.42 | 15.27–17.19 | 224,671,310 | 984.1 | 1,486 | 4 |
| S2-approx | 3.43 | 3.34–3.53 | 112,335,655 | 757.7 | 163 | 4 |
| A1 | 5.52 | 4.98–5.57 | 75,157,486 | 1,303.5 | 328 | 351 |
| A1-gold | 4.07 | 3.89–4.54 | 52,670,428 | 559.8 | 656 | 351 |
| Q1-gold | 0.12 | 0.12–0.13 | 19,385 | 0.2 | 0 | 1,831 |
| Q2-gold | 0.13 | 0.10–0.16 | 40,000 | 1.6 | 0 | 100 |
| D1 | 0.09 | 0.09–0.09 | 122 | 0.9 | 1 | 122 |
| D2 | 0.16 | 0.15–0.16 | 9,796 | 0.4 | 1 | 50 |

### 4.1 Silver tables compared with gold tables

| Pair | Silver (s) | Gold (s) | Speedup | Silver MB read | Gold MB read | Result check |
|---|---:|---:|---:|---:|---:|---|
| Q1 / Q1-gold | 1.52 | 0.12 | 12.7× | 6.6 | 0.2 | identical result |
| A1 / A1-gold | 5.52 | 4.07 | 1.4× | 1,303.5 | 559.8 | identical result |
| Q2 / Q2-gold | 7.77 | 0.13 | 59.8× | 382.7 | 1.6 | same 100 repositories and contributor counts |

### 4.2 Observations from scan statistics

- Q1 reads 6.6 MB while covering the event table through column pruning.
- Trino reads 382.7 MB for the August contributor ranking and 533.7 MB for the repository filter.
- S2-approx completes in 3.43 s. The exact form S2 takes 15.42 s.
- S2 and Q2 have the widest wall-time ranges in this measurement series.

## 5. Memory-bounded query design

With a per-node query memory of 1,200 MB, two forms exceed the limit and fail:

| Form | Dominant memory consumer | Replacement used in the catalog |
|---|---|---|
| Two `count(DISTINCT …)` on `actor_id` and `repo_id` in one aggregation over 112 million rows | hash aggregation | one two-level aggregation per key, joined on the grouping column (S2) |
| Aggregation of every (repository, week) pair before ranking (about 26 million groups) | hash aggregation | rank repositories from star events first, then aggregate only the 20 selected (A1); or read `gold.repo_weekly_growth` (A1-gold) |

The worker JVM heap is set to 55% of the container limit. At 80 %, memory used outside the heap by the storage client and compiled code exceeds the container limit and the operating system terminates the worker.

## 6. SQL text

### Q1

```sql
SELECT event_date, event_type, count(*) AS events
FROM lake.silver.events
GROUP BY event_date, event_type
ORDER BY event_date, event_type;
```

### Q2

```sql
SELECT repo_id, max_by(repo_name, created_at) AS repo_name, count(DISTINCT actor_id) AS contributors, count(*) AS events
FROM lake.silver.events
WHERE created_at >= TIMESTAMP '2025-08-01 00:00:00 UTC' AND created_at < TIMESTAMP '2025-09-01 00:00:00 UTC'
  AND NOT is_bot
  AND event_type IN ('PushEvent','PullRequestEvent','IssuesEvent','IssueCommentEvent','PullRequestReviewEvent',
                     'PullRequestReviewCommentEvent','CommitCommentEvent','GollumEvent','ReleaseEvent')
GROUP BY repo_id
ORDER BY contributors DESC, repo_id
LIMIT 100;
```

### Q3

```sql
SELECT event_date, event_type, count(*) AS events, count(DISTINCT actor_id) AS actors
FROM lake.silver.events
WHERE repo_id = 41881900
GROUP BY event_date, event_type
ORDER BY event_date, event_type;
```

### Q4

```sql
-- The median is exact (lower median) so that results are identical across runs and engines.
WITH org_prs AS (
  SELECT DISTINCT event_id
  FROM lake.silver.events
  WHERE event_type = 'PullRequestEvent' AND org_id IS NOT NULL AND action = 'closed'
), closed AS (
  SELECT date_trunc('week', p.created_at) AS week, p.merged,
         date_diff('second', p.pr_created_at, p.pr_merged_at) AS seconds
  FROM lake.silver.pull_request_events p
  JOIN org_prs o ON p.event_id = o.event_id
), ranked AS (
  SELECT week, merged, seconds,
         row_number() OVER (PARTITION BY week, merged ORDER BY seconds) AS rn,
         count(*) OVER (PARTITION BY week, merged) AS n
  FROM closed
)
SELECT week,
       count(*) AS closed_prs,
       count_if(merged) AS merged_prs,
       CAST(count_if(merged) AS double) / count(*) AS merge_rate,
       max(IF(merged AND rn = (n + 1) / 2, seconds / 3600.0)) AS median_hours
FROM ranked
GROUP BY week
ORDER BY week;
```

### S1

```sql
SELECT date_trunc('week', created_at) AS week, sum(distinct_size) AS commits, count(*) AS pushes,
       approx_distinct(actor_id) AS pushers, approx_distinct(repo_id) AS repositories
FROM lake.silver.push_events
GROUP BY 1
ORDER BY 1;
```

### S2

```sql
-- Two count(DISTINCT) in one SELECT exceed the per-node memory limit; aggregating each key separately does not.
WITH a AS (
  SELECT month, count(*) AS actors, sum(n) AS events
  FROM (SELECT date_trunc('month', created_at) AS month, actor_id, count(*) AS n FROM lake.silver.events GROUP BY 1, 2)
  GROUP BY month
), r AS (
  SELECT month, count(*) AS repositories
  FROM (SELECT date_trunc('month', created_at) AS month, repo_id FROM lake.silver.events GROUP BY 1, 2)
  GROUP BY month
)
SELECT a.month, a.events, a.actors, r.repositories FROM a JOIN r ON a.month = r.month ORDER BY a.month;
```

### S2-approx

```sql
SELECT date_trunc('month', created_at) AS month, count(*) AS events, approx_distinct(actor_id) AS actors,
       approx_distinct(repo_id) AS repositories
FROM lake.silver.events
GROUP BY 1
ORDER BY 1;
```

### A1

```sql
-- Aggregating every (repository, week) before ranking exceeds the per-node memory limit (about 26 M groups).
WITH ranked AS (
  SELECT repo_id, count(*) AS total
  FROM lake.silver.events
  WHERE event_type = 'WatchEvent'
  GROUP BY repo_id
  ORDER BY total DESC, repo_id
  LIMIT 20
), weekly AS (
  SELECT e.repo_id, CAST(date_trunc('week', e.created_at) AS date) AS week, max_by(e.repo_name, e.created_at) AS repo_name,
         count_if(e.event_type = 'WatchEvent') AS stars
  FROM lake.silver.events e
  WHERE e.repo_id IN (SELECT repo_id FROM ranked)
  GROUP BY 1, 2
)
SELECT w.repo_name, w.week, w.stars, w.stars - lag(w.stars) OVER (PARTITION BY w.repo_id ORDER BY w.week) AS change
FROM weekly w JOIN ranked r ON w.repo_id = r.repo_id
ORDER BY r.total DESC, w.week;
```

### A1-gold

```sql
WITH ranked AS (
  SELECT repo_id, sum(stars) AS total FROM lake.gold.repo_weekly_growth GROUP BY 1 ORDER BY total DESC, repo_id LIMIT 20
)
SELECT w.repo_name, w.week_start, w.stars, w.stars - lag(w.stars) OVER (PARTITION BY w.repo_id ORDER BY w.week_start) AS change
FROM lake.gold.repo_weekly_growth w JOIN ranked r ON w.repo_id = r.repo_id
ORDER BY r.total DESC, w.week_start;
```

### Q1-gold

```sql
SELECT activity_date, event_type, sum(events) AS events
FROM lake.gold.daily_type_activity
GROUP BY activity_date, event_type
ORDER BY activity_date, event_type;
```

### Q2-gold

```sql
SELECT repo_id, repo_name, contributors, contribution_events, cdi
FROM lake.gold.repo_community_monthly
WHERE month = DATE '2025-08-01'
ORDER BY contributors DESC, repo_id
LIMIT 100;
```

### D1

```sql
SELECT activity_date, events, active_repos, contributors, sampled_hours
FROM lake.gold.daily_activity
ORDER BY activity_date;
```

### D2

```sql
SELECT rank_in_week, repo_name, signal, stars, stars_baseline, human_contributors, human_contributors_baseline, score
FROM lake.gold.growth_anomalies
WHERE week_start = (SELECT max(week_start) FROM lake.gold.growth_anomalies)
ORDER BY rank_in_week
LIMIT 50;
```
