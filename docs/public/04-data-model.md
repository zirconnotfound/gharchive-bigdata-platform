# Data Model

## 1. Layers

| Layer | Location | Format | Content | Mutability |
|---|---|---|---|---|
| Raw | `s3://gh-raw/year=YYYY/month=MM/day=DD/YYYY-MM-DD-H.json.gz` | Original gzip NDJSON | Byte-identical copy of each downloaded archive | Immutable (object lock, write-once) |
| Silver | Iceberg namespace `silver` | Iceberg / Parquet (zstd) | One shared event table plus one table per event family | Rebuilt or appended per day partition |
| Gold | Iceberg namespace `gold` | Iceberg / Parquet (zstd) | Aggregates and derived metrics for analytics and the dashboard | Daily tables overwritten per month partition; other tables replaced atomically |
| Ops | PostgreSQL schema `ops` | Relational | Ingestion manifest (one row per hourly file: URL, size, checksum, status, attempts, timestamps) | Updated by the downloader |

The raw layer is the lossless record. Silver tables are derived from it deterministically, so any silver or gold table can be rebuilt from raw.

## 2. Strategy for common and event-specific fields

1. **Common fields → `silver.events`.** Every event contributes one row with the envelope fields (identifiers, type, time, actor, repository, organisation) and the generic `action`. Analyses across types (volume, active repositories, contributors, temporal patterns) read only this narrow table.
2. **Event-specific fields → per-family tables.** Payload fields are projected into typed columns in one table per event family. Each row carries `event_id` (join key to `silver.events`) and the denormalised keys used most often (`created_at`, `repo_id`, `actor_id`), so most analyses need no join.
3. **Nested objects are flattened selectively.** Embedded objects such as `pull_request`, `issue`, `comment`, `review` and `forkee` are reduced to the attributes needed for analysis. Long free text (titles, bodies, commit messages) is replaced by its length plus extracted structured references (for example, closing references `fixes #123`). This bounds row width and removes most personal free text.
4. **Repeated values become arrays.** Labels and closing references are stored as `array<string>` / `array<int>` columns.
5. **Fields with no analytical value are dropped.** This covers URL fields, avatar and gravatar fields, `node_id`, and commit-author e-mail addresses.
6. **Unknown fields are ignored but not lost.** Fields added to the source schema later are absent from silver until they are added through Iceberg schema evolution. They remain available in raw.

## 3. Silver tables

Common columns of every per-family table: `event_id BIGINT`, `event_type STRING`, `created_at TIMESTAMP`, `repo_id BIGINT`, `actor_id BIGINT`.

### `silver.events`
| Column | Type | Source |
|---|---|---|
| event_id | BIGINT | `id` |
| event_type | STRING | `type` |
| created_at | TIMESTAMP (UTC) | `created_at` |
| event_date | DATE | derived |
| event_hour | INT | derived |
| actor_id | BIGINT | `actor.id` |
| actor_login | STRING | `actor.login` |
| is_bot | BOOLEAN | `actor.login` ends with `[bot]` |
| repo_id | BIGINT | `repo.id` |
| repo_name | STRING | `repo.name` |
| repo_owner | STRING | prefix of `repo.name` |
| org_id | BIGINT (nullable) | `org.id` |
| org_login | STRING (nullable) | `org.login` |
| action | STRING (nullable) | `payload.action` |
| src_hour | TIMESTAMP | source archive hour (lineage) |

### `silver.push_events` (PushEvent)
`push_id BIGINT`, `ref STRING`, `branch STRING`, `size INT` (commits in push), `distinct_size INT` (new commits), `head_sha STRING`, `before_sha STRING`.

### `silver.pull_request_events` (PullRequestEvent)
`action STRING`, `pr_number INT`, `pr_id BIGINT`, `pr_state STRING`, `merged BOOLEAN`, `draft BOOLEAN`, `pr_created_at TIMESTAMP`, `pr_closed_at TIMESTAMP`, `pr_merged_at TIMESTAMP`, `author_id BIGINT`, `author_association STRING`, `merged_by_id BIGINT`, `additions INT`, `deletions INT`, `changed_files INT`, `commits INT`, `comments INT`, `review_comments INT`, `base_ref STRING`, `head_repo_id BIGINT`, `is_cross_repo BOOLEAN`, `labels ARRAY<STRING>`, `title_len INT`, `body_len INT`, `closing_refs ARRAY<INT>`.

### `silver.issues_events` (IssuesEvent)
`action STRING`, `issue_number INT`, `issue_id BIGINT`, `issue_state STRING`, `state_reason STRING`, `issue_created_at TIMESTAMP`, `issue_closed_at TIMESTAMP`, `author_id BIGINT`, `author_association STRING`, `comments INT`, `labels ARRAY<STRING>`, `title_len INT`, `body_len INT`.

### `silver.issue_comment_events` (IssueCommentEvent)
`action STRING`, `issue_number INT`, `is_pull_request BOOLEAN`, `issue_state STRING`, `issue_author_id BIGINT`, `comment_id BIGINT`, `comment_author_id BIGINT`, `author_association STRING`, `body_len INT`, `closing_refs ARRAY<INT>`.

### `silver.pr_review_events` (PullRequestReviewEvent, PullRequestReviewCommentEvent)
`event_type` distinguishes the two sources. Columns: `pr_number INT`, `pr_author_id BIGINT`, `review_id BIGINT`, `review_state STRING` (reviews only), `comment_id BIGINT` (comments only), `reviewer_id BIGINT`, `author_association STRING`, `submitted_at TIMESTAMP`, `path STRING` (comments only), `body_len INT`.

### `silver.fork_events` (ForkEvent)
`forkee_repo_id BIGINT`, `forkee_full_name STRING`, `language STRING`, `stargazers_count INT`.

### `silver.ref_events` (CreateEvent, DeleteEvent)
`ref STRING`, `ref_type STRING` (`repository` / `branch` / `tag`), `master_branch STRING`, `description_len INT`.

### `silver.release_events` (ReleaseEvent)
`action STRING`, `release_id BIGINT`, `tag_name STRING`, `prerelease BOOLEAN`, `published_at TIMESTAMP`, `asset_count INT`.

### `silver.misc_events` (MemberEvent, GollumEvent, CommitCommentEvent, PublicEvent)
`action STRING`, `member_id BIGINT`, `page_count INT`, `comment_id BIGINT`.

WatchEvent (star) has no payload beyond `action = started`. It is fully represented in `silver.events`.

## 4. Gold tables

| Table | Grain | Main measures | Serves |
|---|---|---|---|
| `gold.daily_type_activity` | date × hour × event_type × is_bot | events, distinct actors, distinct repositories | volume by type, temporal distribution |
| `gold.daily_activity` | date | events, active repositories, actors, contributors, HyperLogLog contributor sketch, sampled hours | active repositories, unique contributors over time |
| `gold.repo_daily_activity` | date × repo_id | pushes, commits, PRs opened/merged/closed, issues opened/closed, comments, reviews, stars, forks, releases, actors, contributors | base table for repository analytics |
| `gold.week_coverage` | week | days, sampled hours, low-coverage hours, events | comparability of weeks |
| `gold.contributor_weekly` | week × actor_id | events by family, repositories touched, is_bot | contributor activity and concentration |
| `gold.period_contributors` | day / week / month / period | exact and approximate unique contributors, relative error | unique contributors |
| `gold.repo_weekly_growth` | week × repo_id | weekly measures, cumulative stars/forks, week-over-week change, baseline and z-score against the trailing 4 full weeks | growth series and detection |
| `gold.repo_trajectory` | repo_id (≥ 100 stars) | stars by half-period, peak share, trajectory class | growth trajectories |
| `gold.growth_anomalies` | week × repo_id | measures, baselines, z-scores, signal, rank | dashboard watch list |
| `gold.repo_segment_mix` | size tier × owner type × automation | repositories and events by family | activity patterns |
| `gold.concentration` | week or period × entity × population | Gini, top-1 %, top-10 %, top-10 share | contributor and repository concentration |
| `gold.issue_pr_links` | repo_id × issue_number × pr_number | link sources, first link time, target kind, issue and PR state | issue-to-PR relationships |
| `gold.pr_lifecycle` | repo_id × pr_number | creation, closing and merge times, durations, author association, observed reviews, linked issues | merge behaviour |
| `gold.issue_pr_weekly` | week × author type | issues and PRs opened/closed/merged, merge rate, time to merge | issue and PR trends |
| `gold.repo_community_monthly` | month × repo_id (≥ 5 contributors) | breadth, balance, interaction, retention, index value | community-development metric |

## 5. Physical layout

| Table | Partitioning | Sort order within files |
|---|---|---|
| `silver.events` | `day(created_at)` (baseline; alternatives are evaluated experimentally) | `event_type`, `repo_id` |
| per-family silver tables | `day(created_at)` | `repo_id`, `created_at` |
| `gold` daily tables | `months(activity_date)` | `activity_date`, `repo_id` |
| other `gold` tables | none | main query keys (week, `repo_id`) |

Target data-file size is 128 MB, adjusted for tables smaller than one file per partition.
