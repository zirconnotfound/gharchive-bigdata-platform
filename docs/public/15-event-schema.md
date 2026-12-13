# Event Schema

Source: GH Archive hourly files (`YYYY-MM-DD-H.json.gz`), one JSON object per line. Observed values come from profiling 24 hourly files of 2025-07-16 (3,765,434 events, 14.72 GB uncompressed, 0 malformed lines). Counts for the full period are given where stated.

## 1. Record structure

Every event has the same envelope and a `payload` whose structure depends on `type`.

| Field | JSON type | Presence | Notes |
|---|---|---|---|
| `id` | string (decimal digits) | 100 % | Unique event identifier. Stored as BIGINT |
| `type` | string | 100 % | One of 15 values in the sampled day (section 2) |
| `created_at` | string, ISO-8601 UTC | 100 % | Always inside the hour of the source file |
| `public` | boolean | 100 % | Not retained |
| `actor` | object | 100 % | `id` (integer) and `login` are retained. URLs, avatar and gravatar attributes are not |
| `repo` | object | 100 % | `id` (integer) and `name` (`owner/name`) are retained. The URL is not |
| `org` | object | 25.45 % | Present only for organisation-owned repositories. `id` and `login` are retained |
| `payload` | object | 100 % | Empty (`{}`) for PublicEvent |

Envelope fields are never null. `org` is absent, not null, when the repository has no organisation.

## 2. Event types and payload heterogeneity

| Event type | Events | Share | Distinct payload paths | Silver table |
|---|---:|---:|---:|---|
| PushEvent | 2,316,532 | 61.52 % | 13 | `push_events` |
| CreateEvent | 459,434 | 12.20 % | 5 | `ref_events` |
| PullRequestEvent | 278,051 | 7.38 % | 146 | `pull_request_events` |
| IssueCommentEvent | 164,031 | 4.36 % | 182 | `issue_comment_events` |
| WatchEvent | 132,605 | 3.52 % | 1 | `events` only |
| PullRequestReviewEvent | 98,294 | 2.61 % | 147 | `pr_review_events` |
| DeleteEvent | 94,911 | 2.52 % | 3 | `ref_events` |
| PullRequestReviewCommentEvent | 71,215 | 1.89 % | 174 | `pr_review_events` |
| IssuesEvent | 63,361 | 1.68 % | 127 | `issues_events` |
| ForkEvent | 33,471 | 0.89 % | 105 | `fork_events` |
| ReleaseEvent | 23,823 | 0.63 % | 56 | `release_events` |
| PublicEvent | 13,295 | 0.35 % | 0 | `misc_events` |
| MemberEvent | 9,844 | 0.26 % | 21 | `misc_events` |
| CommitCommentEvent | 3,505 | 0.09 % | 44 | `misc_events` |
| GollumEvent | 3,062 | 0.08 % | 7 | `misc_events` |

A path is a distinct dotted key (arrays written as `name[]`). Payloads share almost no fields across types: the only common key is `action`, which is present for 8 of the 15 types (absent for PushEvent, CreateEvent, DeleteEvent, ForkEvent, CommitCommentEvent, GollumEvent and PublicEvent), and the objects `pull_request`, `issue`, `comment`, `review`, `forkee`, `release` and `member` appear in different combinations. The 2025-07-01 to 2025-09-30 dataset (85,280,352 events) additionally contains one DiscussionEvent.

**`action` values observed.** PullRequestEvent: `opened`, `closed`, `reopened`. IssuesEvent: `opened`, `closed`, `reopened`. IssueCommentEvent, PullRequestReviewEvent, PullRequestReviewCommentEvent: `created`. ReleaseEvent: `published`. WatchEvent: `started`. MemberEvent: `added`.

**Nesting.** Maximum payload depth per event:

| Depth | 0 | 1 | 2 | 3 | 4 | 5 |
|---|---:|---:|---:|---:|---:|---:|
| Events | 13,295 | 690,088 | 9,844 | 127,289 | 2,472,434 | 452,484 |

**Size.** Record sizes are bimodal: most records are under 2 KB (PushEvent, CreateEvent), while events that embed whole pull-request or issue objects (including repository descriptors of head and base) form a second mode of 15–25 KB. 3,699 records exceed 64 KB.

## 3. Payload fields by event type

For each type the table lists the source path, the observed JSON type with null share where relevant, and the silver column. Paths not listed are not retained. Every retained path is present in 100 % of events of its type unless a presence value is given.

### PushEvent → `push_events`
| Source path | Type | Silver column |
|---|---|---|
| `push_id` | integer | `push_id` |
| `ref` | string | `ref`; `branch` = `ref` without `refs/heads/` |
| `size` | integer | `size` (commits in the push) |
| `distinct_size` | integer | `distinct_size` (new commits) |
| `head` | string | `head_sha` |
| `before` | string | `before_sha` |

Not retained: `commits[]` (array; `sha`, `message`, `url`, `distinct`, `author`), `repository_id`. `commits[].author` carries personal e-mail addresses.

### CreateEvent, DeleteEvent → `ref_events`
| Source path | Type | Silver column |
|---|---|---|
| `ref` | string; null in 30.6 % of CreateEvent (repository creation) | `ref` |
| `ref_type` | string (`repository`, `branch`, `tag`) | `ref_type` |
| `master_branch` | string (CreateEvent only) | `master_branch` |
| `description` | string, null in 62.3 % of CreateEvent | `description_len` (length only) |

`pusher_type` is present in both types and is not retained.

### PullRequestEvent → `pull_request_events`
| Source path | Type | Silver column |
|---|---|---|
| `action` | string | `action` |
| `pull_request.number` | integer | `pr_number` |
| `pull_request.id` | integer | `pr_id` |
| `pull_request.state` | string | `pr_state` |
| `pull_request.merged` | boolean | `merged` |
| `pull_request.draft` | boolean | `draft` |
| `pull_request.created_at` | string | `pr_created_at` |
| `pull_request.closed_at` | string, null in 51.8 % | `pr_closed_at` |
| `pull_request.merged_at` | string, null in 61.9 % | `pr_merged_at` |
| `pull_request.user.id` | integer | `author_id` |
| `pull_request.merged_by.id` | integer; present in 38.06 % (merged PRs) | `merged_by_id` |
| `pull_request.author_association` | string | `author_association` |
| `pull_request.additions`, `deletions`, `changed_files`, `commits`, `comments`, `review_comments` | integer | same names |
| `pull_request.base.ref` | string | `base_ref` |
| `pull_request.head.repo.id`, `pull_request.base.repo.id` | integer | `head_repo_id`; `is_cross_repo` = head repository id differs from base repository id |
| `pull_request.labels[].name` | array of strings | `labels` |
| `pull_request.title` | string | `title_len` (length only) |
| `pull_request.body` | string, null in 26.1 % | `body_len`; `closing_refs` |

`closing_refs` holds the issue numbers matched by `(?i)(close[sd]?|fix(e[sd])?|resolve[sd]?)\s*:?\s+#(\d+)` in the body.

### IssuesEvent → `issues_events`
| Source path | Type | Silver column |
|---|---|---|
| `action` | string | `action` |
| `issue.number`, `issue.id` | integer | `issue_number`, `issue_id` |
| `issue.state` | string | `issue_state` |
| `issue.state_reason` | string, null in 61.1 % | `state_reason` |
| `issue.created_at` | string | `issue_created_at` |
| `issue.closed_at` | string, null in 62.6 % | `issue_closed_at` |
| `issue.user.id` | integer | `author_id` |
| `issue.author_association` | string | `author_association` |
| `issue.comments` | integer | `comments` |
| `issue.labels[].name` | array of strings | `labels` |
| `issue.title`, `issue.body` (body null in 11.3 %) | string | `title_len`, `body_len` |

### IssueCommentEvent → `issue_comment_events`
| Source path | Type | Silver column |
|---|---|---|
| `action` | string | `action` |
| `issue.number` | integer | `issue_number` |
| `issue.pull_request` | object; present in 66.46 % | `is_pull_request` (true when present) |
| `issue.state` | string | `issue_state` |
| `issue.user.id` | integer | `issue_author_id` |
| `comment.id` | integer | `comment_id` |
| `comment.user.id` | integer | `comment_author_id` |
| `comment.author_association` | string | `author_association` |
| `comment.body` | string | `body_len`; `closing_refs` |

### PullRequestReviewEvent, PullRequestReviewCommentEvent → `pr_review_events`
`event_type` distinguishes the two sources.

| Silver column | PullRequestReviewEvent | PullRequestReviewCommentEvent |
|---|---|---|
| `pr_number` | `pull_request.number` | `pull_request.number` |
| `pr_author_id` | `pull_request.user.id` | `pull_request.user.id` |
| `review_id` | `review.id` | `comment.pull_request_review_id` |
| `review_state` | `review.state` | null |
| `comment_id` | null | `comment.id` |
| `reviewer_id` | `review.user.id` | `comment.user.id` |
| `author_association` | `review.author_association` | `comment.author_association` |
| `submitted_at` | `review.submitted_at` | null |
| `path` | null | `comment.path` |
| `body_len` | length of `review.body` (the source body is null in 64.3 %) | length of `comment.body` |

### ForkEvent → `fork_events`
| Source path | Type | Silver column |
|---|---|---|
| `forkee.id` | integer | `forkee_repo_id` |
| `forkee.full_name` | string | `forkee_full_name` |
| `forkee.language` | null in 100 % of the sample (a new fork has no detected language) | `language` |
| `forkee.stargazers_count` | integer | `stargazers_count` |

`forkee` is an object with about 100 attributes (mostly URLs); only the four above are retained.

### ReleaseEvent → `release_events`
| Source path | Type | Silver column |
|---|---|---|
| `action` | string | `action` |
| `release.id` | integer | `release_id` |
| `release.tag_name` | string | `tag_name` |
| `release.prerelease` | boolean | `prerelease` |
| `release.published_at` | string | `published_at` |
| `release.assets[]` | array | `asset_count` (array length) |

### MemberEvent, GollumEvent, CommitCommentEvent, PublicEvent → `misc_events`
| Event type | Source path | Silver column |
|---|---|---|
| MemberEvent | `action`; `member.id` | `action`; `member_id` |
| GollumEvent | `pages[]` | `page_count` (array length) |
| CommitCommentEvent | `comment.id` | `comment_id` |
| PublicEvent | none | none |

### WatchEvent
Payload is `{"action": "started"}` only. It is fully represented in the common event table.

## 4. Common event table (`events`)

One row per event, for all types.

| Column | Type | Source |
|---|---|---|
| `event_id` | BIGINT | `id` |
| `event_type` | STRING | `type` |
| `created_at` | TIMESTAMP (UTC) | `created_at` |
| `event_date`, `event_hour` | DATE, INT | derived from `created_at` |
| `actor_id`, `actor_login` | BIGINT, STRING | `actor.id`, `actor.login` |
| `is_bot` | BOOLEAN | `actor.login` ends with `[bot]` |
| `repo_id`, `repo_name` | BIGINT, STRING | `repo.id`, `repo.name` |
| `repo_owner` | STRING | part of `repo.name` before `/` |
| `org_id`, `org_login` | BIGINT, STRING (nullable) | `org.id`, `org.login` |
| `action` | STRING (nullable) | `payload.action` |
| `src_hour` | TIMESTAMP | hour in the source file name |

Every family table also carries `event_id`, `event_type`, `created_at`, `repo_id` and `actor_id`.

## 5. Null semantics

| Condition | Representation |
|---|---|
| Source value is JSON `null` | SQL NULL |
| Optional object absent (`org`, `merged_by`) | SQL NULL in all columns derived from it |
| Column defined for a different source (for example `review_state` on review-comment rows, `comment_id` on review rows) | SQL NULL by design |
| Pull request not closed or not merged | `pr_closed_at`, `pr_merged_at` NULL |
| Issue not closed | `issue_closed_at`, `state_reason` NULL |

Observed rate of unexpected nulls in required columns after parsing: 0, except 0.003 % of pull-request rows without `author_id` and `pr_created_at`.

## 6. Data minimisation

Retained text is reduced to lengths (`title_len`, `body_len`, `description_len`). Dropped as having no analytical value: URL attributes, avatar and gravatar attributes, `node_id`, reactions, `diff_hunk`, repository descriptors nested in pull requests and issues. Commit-author e-mail addresses (`payload.commits[].author.email`) are not read.

## 7. Schema changes over time

Samples outside the 2025-06-01 to 2025-09-30 period show the schema is not stable.

| Date of sample | Observed change |
|---|---|
| 2025-12-15 | PushEvent payload no longer contains `commits`, `size`, `distinct_size`. CreateEvent and DeleteEvent gain `full_ref`. IssuesEvent gains `assignee` and `assignees`. ForkEvent gains `action`. New type DiscussionEvent |
| 2026-10-15 | About 4,900 events per hour. PushEvent, CreateEvent and DeleteEvent are absent. IssuesEvent gains `label` and `labels` |

Handling: the parser reads an explicit schema, so unknown fields are skipped and unknown event types still reach the common event table (one DiscussionEvent in the period). New fields enter a family table through Iceberg schema evolution (an added nullable column) followed by a rebuild of the affected days from the raw archives. If later periods were loaded, columns that depend on fields removed by the source (`size`, `distinct_size` of PushEvent) would be NULL for those days.
