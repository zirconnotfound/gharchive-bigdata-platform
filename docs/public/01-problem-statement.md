# Problem Statement — Mining the Global Open-Source Software Ecosystem

## 1. Background

GitHub records public activity as typed events: pushes, issues, pull requests, comments, reviews, forks, stars (WatchEvent), releases and repository/branch creation. GH Archive publishes these events as one gzip-compressed, newline-delimited JSON file per hour. Each record shares a common envelope (`id`, `type`, `actor`, `repo`, `org`, `public`, `created_at`) and carries a `payload` whose structure depends on the event type and may contain deeply nested objects (for example a full pull-request or issue object).

The data is large (roughly 2 GB compressed per day in 2025), semi-structured and heterogeneous. Analysing it efficiently requires a distributed platform that preserves the raw archives, resolves the nested structure into an analytical schema, stores it in a columnar table format and serves aggregate queries interactively.

## 2. Business question

How can a scalable data platform characterise the evolution of the open-source ecosystem and detect repositories or communities whose activity is changing rapidly?

## 3. Analytical sub-questions

| # | Sub-question | Main output |
|---|---|---|
| Q1 | How is activity distributed across event types, and how does the number of active repositories change over time? | Daily/weekly event volume by type; active repositories per day/week |
| Q2 | How many unique contributors are active, and what are the relative patterns of Push, Issue, Pull Request and Fork activity? | Unique actors per period; event-mix per repository segment |
| Q3 | What growth trajectories do repositories follow? | Weekly activity, star and fork series per repository |
| Q4 | How concentrated is activity among repositories and contributors? | Top-k share, Gini coefficient, share of automated (bot) accounts |
| Q5 | How do issues relate to pull requests (opening, linking, closing, merging)? | Issue-to-PR ratios, PR merge rate, time to merge |
| Q6 | When does activity happen (hour of day, day of week) and which repositories grow unusually fast? | Temporal distribution; growth-anomaly list against a rolling baseline |
| Q7 | Which repositories are developing a broad, collaborative and stable contributor community? | Community Development Index (breadth, balance, interaction, retention) per repository and month, with interpretation |

## 4. Scope

| Item | Value |
|---|---|
| Source | GH Archive hourly archives (`https://data.gharchive.org/YYYY-MM-DD-H.json.gz`) |
| Period | 2025-06-01 to 2025-09-30 (4 months) |
| Sampling | 6 hours per day, evenly spaced every 4 hours; the starting offset rotates by day (`hours(n) = {n mod 4 + 4k, k = 0..5}`, with `n` counted from 1 June for June and from 1 July for July–September), so within each of the two ranges every 4 consecutive days cover all 24 hours |
| Files | 732 hourly archives |
| Compressed size | 58.7 GB (measured) |
| Events | 112,335,655 distinct events (measured) |

**Period rationale.** From October 2025 the GitHub Events API reduced event payloads (for example, PushEvent no longer includes `commits`, `size` and `distinct_size`). By late 2026 hourly archives contain only a few thousand events and no PushEvent, CreateEvent or DeleteEvent records. The selected period is the most recent interval with complete payloads.

**Sampling rationale.** The full period is about 235 GB compressed. Sampling 25 % of the hours keeps the dataset within the available storage while preserving (a) a continuous daily series, (b) balanced coverage of all time zones within each day and (c) coverage of all 24 hours of the day every 4 days. Counts are reported as sampled values. Comparisons between days use identical sampling weights.

## 5. Success criteria

1. Raw hourly archives are downloaded automatically and stored unchanged in object storage. Re-running the downloader is idempotent.
2. Every event in the raw layer is represented in the curated tables, or is accounted for in data-quality reports (duplicates, malformed records).
3. Curated data are stored as partitioned Parquet/Iceberg tables, with common fields in a shared event table and type-specific fields in per-type tables.
4. All analytical sub-questions are answered by distributed jobs and SQL queries over tens of millions of events.
5. A dashboard presents the results interactively.
6. Experiments quantify: raw JSON vs columnar storage; data scale (10M → 50M → 85.3M events of July–September → the full dataset of 112.3M events); at least two partition layouts; scale-out across worker counts; recovery after a worker is terminated; and the dominant cost in at least one Spark execution plan.
7. The full system runs on Kubernetes and can be reproduced from the repository.
