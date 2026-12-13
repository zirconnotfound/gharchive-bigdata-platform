# Transformation Specification: Raw to Silver

## 1. Scope

The silver job converts the raw hourly GH Archive files into typed Apache Iceberg tables.

| Item | Value |
|---|---|
| Input | `s3a://gh-raw/year=YYYY/month=MM/day=DD/YYYY-MM-DD-H.json.gz` — 732 files, 58.66 GB, 2025-06-01 to 2025-09-30 (6 hours per day) |
| Output | Namespace `lake.silver`: 1 envelope table and 9 event-family tables; data-quality log `lake.ops.dq_batches` |
| Engine | Apache Spark 3.5.9 on Kubernetes (Spark Operator), Iceberg 1.10.2, JDBC catalog |
| Unit of work | Batch of 2 consecutive days (12 files) |
| Idempotency | Each batch overwrites only the day partitions it produces (`overwritePartitions`); re-running a batch yields the same table state |

## 2. Processing steps per batch

1. **Read with an explicit schema.** Only the envelope fields and the payload fields used downstream are declared. Undeclared fields are skipped by the parser, including URLs, avatars, full repository descriptors and commit author e-mail addresses. Records that cannot be parsed are kept in the `_corrupt_record` column (`PERMISSIVE` mode). Each gzip file is read by one task, because gzip is not splittable.
2. **Flatten.** Every record becomes one wide row:
   - typed timestamps;
   - nested identifiers lifted to columns;
   - long text replaced by its length;
   - closing references (`closes #N`, `fixes #N`, `resolves #N`) extracted from pull-request and comment bodies;
   - source hour taken from the file name.
3. **Measure.** Count raw rows, corrupt rows, distinct `event_id` values, rows with a null key (`event_id`, `repo_id`, `actor_id`, `created_at`) and input files.
4. **Clean.** Drop corrupt rows and rows without `event_id` or `created_at`, then deduplicate on `event_id`.
5. **Project.** Write the envelope table and the nine family tables from the same cleaned frame, which is persisted in memory and on disk.
6. **Log.** Append one record to `lake.ops.dq_batches` with the counts, the rows per event type and the stage durations.

## 3. Field rules

| Rule | Definition |
|---|---|
| `event_id` | `id` cast to BIGINT |
| `created_at`, `*_at` | ISO-8601 string parsed to TIMESTAMP (UTC) |
| `event_date`, `event_hour` | Derived from `created_at` |
| `src_hour` | Hour encoded in the source file name |
| `is_bot` | `actor_login` ends with `[bot]` |
| `repo_owner` | Part of `repo_name` before `/` |
| `branch` | `ref` without the `refs/heads/` prefix |
| `is_cross_repo` | Head repository id differs from base repository id |
| `title_len`, `body_len`, `description_len` | Character length of the text; the text itself is not stored |
| `closing_refs` | Issue numbers matched by `(?i)(close[sd]?|fix(e[sd])?|resolve[sd]?)\s*:?\s+#(\d+)` |
| `labels` | Array of label names |
| `pr_review_events.review_id` | `comment.pull_request_review_id` for review comments, `review.id` for reviews |

## 4. Silver tables

All tables are partitioned by `days(created_at)`. Within each file, rows are sorted by `repo_id, created_at`; for `events` the sort is `event_type, repo_id`. Files are Parquet with zstd compression and a 128 MB target size. Every family table also contains `event_id, event_type, created_at, repo_id, actor_id`.

| Table | Event types | Main columns |
|---|---|---|
| `events` | all | `event_date`, `event_hour`, `actor_login`, `is_bot`, `repo_name`, `repo_owner`, `org_id`, `org_login`, `action`, `src_hour` |
| `push_events` | PushEvent | `push_id`, `ref`, `branch`, `size`, `distinct_size`, `head_sha`, `before_sha` |
| `pull_request_events` | PullRequestEvent | `action`, `pr_number`, `pr_id`, `pr_state`, `merged`, `draft`, `pr_created_at`, `pr_closed_at`, `pr_merged_at`, `author_id`, `author_association`, `merged_by_id`, `additions`, `deletions`, `changed_files`, `commits`, `comments`, `review_comments`, `base_ref`, `head_repo_id`, `is_cross_repo`, `labels`, `title_len`, `body_len`, `closing_refs` |
| `issues_events` | IssuesEvent | `action`, `issue_number`, `issue_id`, `issue_state`, `state_reason`, `issue_created_at`, `issue_closed_at`, `author_id`, `author_association`, `comments`, `labels`, `title_len`, `body_len` |
| `issue_comment_events` | IssueCommentEvent | `action`, `issue_number`, `is_pull_request`, `issue_state`, `issue_author_id`, `comment_id`, `comment_author_id`, `author_association`, `body_len`, `closing_refs` |
| `pr_review_events` | PullRequestReviewEvent, PullRequestReviewCommentEvent | `pr_number`, `pr_author_id`, `review_id`, `review_state`, `comment_id`, `reviewer_id`, `author_association`, `submitted_at`, `path`, `body_len` |
| `fork_events` | ForkEvent | `forkee_repo_id`, `forkee_full_name`, `language`, `stargazers_count` |
| `ref_events` | CreateEvent, DeleteEvent | `ref`, `ref_type`, `master_branch`, `description_len` |
| `release_events` | ReleaseEvent | `action`, `release_id`, `tag_name`, `prerelease`, `published_at`, `asset_count` |
| `misc_events` | MemberEvent, GollumEvent, CommitCommentEvent, PublicEvent | `action`, `member_id`, `page_count`, `comment_id` |

WatchEvent and DiscussionEvent are present in `events` only.

## 5. Data-quality results (full period)

| Check | Result |
|---|---|
| Batches / files processed | 61 / 732 |
| Rows read from raw | 112,335,670 |
| Corrupt (unparseable) rows | 0 |
| Rows with null key fields | 0 |
| Duplicate `event_id` rows removed | 15 |
| Rows in `silver.events` | 112,335,655 |
| Duplicate `event_id` in any silver table | 0 |
| Family-table row count equals `events` count of its types | 9 of 9 tables |
| Events whose `created_at` hour differs from the source-file hour | 0 |
| Merged PRs without `merged_at`, or `merged_at` without `merged` | 0 / 0 |
| Null rate of required columns | 0, except `pull_request_events.author_id` and `pr_created_at` (0.002 %) |

| Event type | Rows |
|---|---|
| PushEvent | 70,720,972 |
| CreateEvent | 13,529,033 |
| PullRequestEvent | 8,170,662 |
| IssueCommentEvent | 4,344,537 |
| WatchEvent | 3,870,053 |
| DeleteEvent | 2,790,215 |
| PullRequestReviewEvent | 2,376,408 |
| IssuesEvent | 2,329,760 |
| PullRequestReviewCommentEvent | 1,770,931 |
| ForkEvent | 925,539 |
| ReleaseEvent | 632,085 |
| PublicEvent | 381,407 |
| MemberEvent | 299,716 |
| GollumEvent | 101,191 |
| CommitCommentEvent | 93,145 |
| DiscussionEvent | 1 |

**Structural nulls.** These columns are null by design and do not indicate missing data:
- `pr_closed_at` and `pr_merged_at` for open pull requests;
- `issue_closed_at` and `state_reason` for open issues;
- `review_state` and `submitted_at` on review-comment rows;
- `comment_id` and `path` on review rows;
- `fork_events.language`: the source reports no language for a newly created fork.

The rates of these nulls were the same on 2025-07-01 and 2025-09-15.

**Derived indicators (full period).**

| Indicator | Value |
|---|---|
| Share of events by `[bot]` accounts | 26.28 % |
| Pull-request events whose body contains a closing reference | 197,268 (2.41 %) |
| Cross-repository pull-request events | 22.29 % |

## 6. Storage and run time

| Table | Parquet size (GB) |
|---|---|
| push_events | 4.294 |
| events | 2.961 |
| pull_request_events | 0.330 |
| ref_events | 0.288 |
| pr_review_events | 0.126 |
| issue_comment_events | 0.112 |
| issues_events | 0.075 |
| fork_events | 0.033 |
| release_events | 0.018 |
| misc_events | 0.016 |
| **Total silver** | **8.3** (7.1 times smaller than the 58.66 GB of compressed raw input) |

| Run | Value |
|---|---|
| Resources | 3 executors × 2 cores, 1.4 GB heap + 0.9 GB overhead each; driver 1 core, 1 GB |
| Wall-clock time | 64 min for July–September (46 batches, ≈ 80 s per 2-day batch); about 21 min for June (15 batches) |
| Sum of stage times over 19 sampled batches of July–September | parse 1,305 s, deduplicate 343 s, write 364 s |
