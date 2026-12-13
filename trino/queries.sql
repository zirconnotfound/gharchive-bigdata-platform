-- Standard query catalog (W8). Each query starts with "-- name: <id> | <title>" and ends with ";".
-- Catalog: lake. Run with the Trino CLI (see the setup guide).

-- name: Q1 | Events per day and type (full scan, 2 columns)
SELECT event_date, event_type, count(*) AS events
FROM lake.silver.events
GROUP BY event_date, event_type
ORDER BY event_date, event_type;

-- name: Q2 | Top 100 repositories by distinct human contributors in August
SELECT repo_id, max_by(repo_name, created_at) AS repo_name, count(DISTINCT actor_id) AS contributors, count(*) AS events
FROM lake.silver.events
WHERE created_at >= TIMESTAMP '2025-08-01 00:00:00 UTC' AND created_at < TIMESTAMP '2025-09-01 00:00:00 UTC'
  AND NOT is_bot
  AND event_type IN ('PushEvent','PullRequestEvent','IssuesEvent','IssueCommentEvent','PullRequestReviewEvent',
                     'PullRequestReviewCommentEvent','CommitCommentEvent','GollumEvent','ReleaseEvent')
GROUP BY repo_id
ORDER BY contributors DESC, repo_id
LIMIT 100;

-- name: Q3 | Full activity history of one repository (selective point filter)
SELECT event_date, event_type, count(*) AS events, count(DISTINCT actor_id) AS actors
FROM lake.silver.events
WHERE repo_id = 41881900
GROUP BY event_date, event_type
ORDER BY event_date, event_type;

-- name: Q4 | Weekly PR merge rate and median time to merge, organisation-owned repositories (filter, join, window)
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

-- name: S1 | Large scan: commits, pushers and repositories per week from 70.7 M push events
SELECT date_trunc('week', created_at) AS week, sum(distinct_size) AS commits, count(*) AS pushes,
       approx_distinct(actor_id) AS pushers, approx_distinct(repo_id) AS repositories
FROM lake.silver.push_events
GROUP BY 1
ORDER BY 1;

-- name: S2 | Large scan: exact distinct actors and repositories per month (112 M rows), one aggregation per key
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

-- name: S2-approx | Same as S2 with approximate distinct counts (HyperLogLog)
SELECT date_trunc('month', created_at) AS month, count(*) AS events, approx_distinct(actor_id) AS actors,
       approx_distinct(repo_id) AS repositories
FROM lake.silver.events
GROUP BY 1
ORDER BY 1;

-- name: A1 | Top 20 repositories by stars with weekly momentum (silver: rank first, then aggregate the 20)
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

-- name: A1-gold | Same result as A1 from gold.repo_weekly_growth
WITH ranked AS (
  SELECT repo_id, sum(stars) AS total FROM lake.gold.repo_weekly_growth GROUP BY 1 ORDER BY total DESC, repo_id LIMIT 20
)
SELECT w.repo_name, w.week_start, w.stars, w.stars - lag(w.stars) OVER (PARTITION BY w.repo_id ORDER BY w.week_start) AS change
FROM lake.gold.repo_weekly_growth w JOIN ranked r ON w.repo_id = r.repo_id
ORDER BY r.total DESC, w.week_start;

-- name: Q1-gold | Same result as Q1 from gold.daily_type_activity
SELECT activity_date, event_type, sum(events) AS events
FROM lake.gold.daily_type_activity
GROUP BY activity_date, event_type
ORDER BY activity_date, event_type;

-- name: Q2-gold | Same ranking basis as Q2 from gold.repo_community_monthly (repositories with >= 5 contributors)
SELECT repo_id, repo_name, contributors, contribution_events, cdi
FROM lake.gold.repo_community_monthly
WHERE month = DATE '2025-08-01'
ORDER BY contributors DESC, repo_id
LIMIT 100;

-- name: D1 | Dashboard: daily activity and contributors
SELECT activity_date, events, active_repos, contributors, sampled_hours
FROM lake.gold.daily_activity
ORDER BY activity_date;

-- name: D2 | Dashboard: growth watch list of the latest week
SELECT rank_in_week, repo_name, signal, stars, stars_baseline, human_contributors, human_contributors_baseline, score
FROM lake.gold.growth_anomalies
WHERE week_start = (SELECT max(week_start) FROM lake.gold.growth_anomalies)
ORDER BY rank_in_week
LIMIT 50;
