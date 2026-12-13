# Dataset and Data-Quality Report — GH Archive

## 1. Source

| Item | Value |
|---|---|
| Publisher | GH Archive (`https://data.gharchive.org`) |
| Unit | One file per UTC hour: `YYYY-MM-DD-H.json.gz` (hour without leading zero) |
| Encoding | gzip-compressed, newline-delimited JSON, one GitHub event per line |
| Licence | Public data |

## 2. Volume measurements

**Full-year scan.** An HTTP HEAD request was sent to each of the 8,760 hourly files from 2024-10-01 to 2025-09-30.

| Month | Compressed size (GB) |
|---|---|
| 2024-10 | 65.2 |
| 2024-11 | 86.4 |
| 2024-12 | 68.3 |
| 2025-01 | 71.1 |
| 2025-02 | 70.9 |
| 2025-03 | 79.6 |
| 2025-04 | 76.5 |
| 2025-05 | 72.4 |
| 2025-06 | 56.4 |
| 2025-07 | 57.7 |
| 2025-08 | 61.4 |
| 2025-09 | 59.2 |
| **Total** | **824.9** |

Two files are unavailable: 2025-06-12 17:00 and 18:00 UTC.

**Profiling sample.** All 24 hours of 2025-07-16 were profiled.

| Metric | Value |
|---|---|
| Compressed size | 1.97 GB |
| Uncompressed size | 14.72 GB (compression ratio 7.46×) |
| Events | 3,765,434 |
| Events per hour | 140,422 – 170,210 |
| Events per compressed GB | 1.91 million |
| Mean record size | 3.9 KB |

**Selected dataset.** 2025-06-01 to 2025-09-30, sampled at 6 hours per day (732 files).

| Metric | Value |
|---|---|
| Compressed size | 58.66 GB |
| Uncompressed size (estimated) | ≈ 440 GB |
| Records (measured) | 112,335,670 |
| Distinct events | 112,335,655 (15 records repeat an `event_id`) |

**Ingested volume per month.** Every file was fully decompressed during ingestion to validate gzip integrity. Record counts include the final record of files that omit the trailing newline.

| Month | Files | Compressed (GB) | Records |
|---|---|---|---|
| 2025-06 | 180 | 14.10 | 27,055,312 |
| 2025-07 | 186 | 14.36 | 28,527,930 |
| 2025-08 | 186 | 15.33 | 28,540,868 |
| 2025-09 | 180 | 14.86 | 28,211,560 |
| **Total** | **732** | **58.66** | **112,335,670** |

Records per file: mean 153,464, maximum 174,933. Three source files are valid gzip archives but contain far fewer events than a normal hour: 2025-09-08 21:00 UTC (526 records), 2025-09-08 17:00 UTC (37,196) and 2025-09-11 16:00 UTC (83,286). These three files also omit the newline after their final record. They are kept unchanged in the raw layer; hourly metrics flag them as low-coverage hours.

## 3. Record structure

### 3.1 Common envelope

| Field | Type | Presence | Description |
|---|---|---|---|
| `id` | string (numeric) | 100 % | Event identifier |
| `type` | string | 100 % | Event type (15 distinct values) |
| `actor` | object | 100 % | `id`, `login`, `display_login`, `gravatar_id`, `url`, `avatar_url` |
| `repo` | object | 100 % | `id`, `name` (`owner/name`), `url` |
| `org` | object | 25.5 % | `id`, `login`, `gravatar_id`, `url`, `avatar_url`; present only for organisation-owned repositories |
| `payload` | object | 100 % | Type-specific content |
| `public` | boolean | 100 % | Always true in the public archive |
| `created_at` | string (ISO-8601 UTC) | 100 % | Event timestamp |

No top-level field contains `null`. The `url`, `avatar_url` and `gravatar_id` fields can be derived from identifiers and carry no analytical value.

### 3.2 Event types and payloads (2025-07-16)

| Event type | Events | Share | Top-level payload fields | `action` values |
|---|---|---|---|---|
| PushEvent | 2,316,532 | 61.52 % | `push_id`, `repository_id`, `ref`, `head`, `before`, `size`, `distinct_size`, `commits[]` | — |
| CreateEvent | 459,434 | 12.20 % | `ref` (nullable), `ref_type`, `master_branch`, `description` (nullable), `pusher_type` | — |
| PullRequestEvent | 278,051 | 7.38 % | `action`, `number`, `pull_request{…}` | opened 143,177 · closed 133,756 · reopened 1,118 |
| IssueCommentEvent | 164,031 | 4.36 % | `action`, `issue{…}`, `comment{…}` | created |
| WatchEvent (star) | 132,605 | 3.52 % | `action` | started |
| PullRequestReviewEvent | 98,294 | 2.61 % | `action`, `pull_request{…}`, `review{…}` | created |
| DeleteEvent | 94,911 | 2.52 % | `ref`, `ref_type`, `pusher_type` | — |
| PullRequestReviewCommentEvent | 71,215 | 1.89 % | `action`, `pull_request{…}`, `comment{…}` | created |
| IssuesEvent | 63,361 | 1.68 % | `action`, `issue{…}` | opened 38,929 · closed 23,445 · reopened 987 |
| ForkEvent | 33,471 | 0.89 % | `forkee{…}` (new repository object) | — |
| ReleaseEvent | 23,823 | 0.63 % | `action`, `release{…}` | published |
| PublicEvent | 13,295 | 0.35 % | (empty) | — |
| MemberEvent | 9,844 | 0.26 % | `action`, `member{…}` | added |
| CommitCommentEvent | 3,505 | 0.09 % | `comment{…}` | — |
| GollumEvent (wiki) | 3,062 | 0.08 % | `pages[]` | — |

### 3.3 Nesting and record size

| Maximum payload nesting depth | Events |
|---|---|
| 0 (empty payload) | 13,295 |
| 1 | 690,088 |
| 2 | 9,844 |
| 3 | 127,289 |
| 4 | 2,472,434 |
| 5 | 452,484 |

Record sizes are bimodal. 78 % of records are under 2 KB (mainly PushEvent and CreateEvent). A second mode at 15–25 KB comes from events that embed full pull-request or issue objects, including repository descriptors for both head and base. 3,699 records exceed 64 KB. Most bytes therefore come from a minority of event types. This is why type-specific projection matters in the columnar layer.

## 4. Data-quality observations (2025-07-16)

| Check | Result |
|---|---|
| Malformed JSON lines | 0 |
| Duplicate `id` within the day | 0 |
| `created_at` outside the file's hour | 0 |
| Null envelope fields | 0 |
| Accounts with login ending in `[bot]` | 2,046 accounts producing 23.51 % of all events |
| Most active single account | 532,284 events (14.1 %) |
| Distinct repositories | 891,612 |
| Distinct actors | 660,409 |

**Concentration.**

| Entity | Top 1 % share of events | Gini coefficient |
|---|---|---|
| Repositories | 29.5 % | 0.633 |
| Actors | 45.6 % | 0.713 |

**Implications for processing**
1. Automated accounts dominate a large share of activity. Contributor metrics must be reported both including and excluding bot accounts.
2. Activity per actor and per repository is highly skewed. Aggregations keyed by actor or repository are expected to show shuffle-partition skew.
3. No duplicates were found within one day. Deduplication on `id` is still applied across the whole dataset; over the full period it removed 15 repeated records (section 5).
4. `payload.commits[].author.email` contains personal e-mail addresses. The curated layer drops this field and keeps only commit counts and SHA values.

## 5. Data-quality results (full period)

Measured while building the curated tables from all 732 files, and by reconciliation checks on the result.

| Check | Result |
|---|---|
| Rows read from the raw archives | 112,335,670 |
| Corrupt (unparseable) rows | 0 |
| Rows with a null key field (`event_id`, `repo_id`, `actor_id`, `created_at`) | 0 |
| Repeated `event_id` rows removed | 15 |
| Rows in the curated event table | 112,335,655 |
| Repeated `event_id` in any curated table | 0 |
| Per-type tables whose row count equals the event table for their types | 9 of 9 |
| Events whose `created_at` hour differs from the hour of the source file | 0 |
| Merged pull requests without a merge time, or a merge time without the merged flag | 0 / 0 |
| Null rate of required columns | 0, except 0.002 % of pull-request rows without author and creation time |
| Hours with fewer than 60 % of the median event count | 3, all in the week of 2025-09-08 (listed in section 2) |
| Share of events by `[bot]` accounts | 26.28 % |

**Nulls by design.** Open pull requests have no close or merge time, open issues have no close time or state reason, review rows and review-comment rows each lack the columns of the other, and a new fork has no detected language.

**Coverage.** The dataset holds 6 of the 24 hours of each day. All counts are counts observed in the sampled hours.

## 6. Schema changes outside the selected period

| Date of sample | Observed change |
|---|---|
| 2025-12-15 | PushEvent payload no longer contains `commits`, `size`, `distinct_size`. CreateEvent/DeleteEvent gain `full_ref`. IssuesEvent gains `assignee`/`assignees`. ForkEvent gains `action`. New type `DiscussionEvent`. |
| 2026-10-15 | About 4,900 events per hour. PushEvent, CreateEvent and DeleteEvent are absent. IssuesEvent gains `label`/`labels`. |
