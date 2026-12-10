# Analytics Specification and Results

## 1. Scope and conventions

**Input.** 85,280,352 distinct GitHub events from 2025-07-01 to 2025-09-30, sampled at 6 hours per day (552 hourly archives). The hour offset rotates daily, so every 4 consecutive days cover all 24 hours. All counts are counts observed in the sampled hours.

| Term | Definition |
|---|---|
| Bot | Account whose login ends with `[bot]` |
| Contributor | Non-bot account with at least one contribution event: Push, PullRequest, Issues, IssueComment, PullRequestReview, PullRequestReviewComment, CommitComment, Gollum or Release. Stars (Watch) and forks express interest and are excluded |
| Active repository | Repository with at least one event in the period |
| Week | ISO week starting Monday. 2025-06-30 (6 days) and 2025-09-29 (2 days) are partial weeks |
| Full week | 7 days, 42 sampled hours. There are 12 full weeks (2025-07-07 to 2025-09-28) |
| Low-coverage hour | Hourly file with fewer than 60 % of the median event count. There are 3, all in the week of 2025-09-08 |
| Interaction event | IssueComment, PullRequestReview, PullRequestReviewComment or CommitComment |

## 2. Gold layer

The job reads the silver Iceberg tables and writes the namespace `gold` (Spark 3.5.9, 3 executors × 2 cores, 1.4 GB heap + 0.9 GB overhead each).

**Incremental processing.** The three daily tables are partitioned by month. A run for a date range widens it to whole months and overwrites only those partitions. All other tables are derived over the whole period and replaced atomically. Each build appends row count and duration to `lake.ops.gold_runs`.

| Table | Grain | Rows | Size (MB) | Build time (s) |
|---|---|---|---|---|
| `daily_type_activity` | date × hour × event type × bot flag | 14,629 | 0.13 | 82.6 |
| `daily_activity` | date, with a HyperLogLog sketch of contributors | 92 | 0.67 | 53.0 |
| `repo_daily_activity` | date × repository | 28,529,334 | 594.6 | 214.0 |
| `week_coverage` | week | 14 | <0.01 | 16.8 |
| `contributor_weekly` | week × account | 14,706,252 | 183.6 | 89.0 |
| `period_contributors` | day, week, month and period | 110 | <0.01 | 37.2 |
| `repo_weekly_growth` | week × repository | 19,915,156 | 499.3 | 116.5 |
| `repo_trajectory` | repository with at least 100 stars | 2,437 | 0.08 | 29.6 |
| `growth_anomalies` | week × repository above threshold | 2,813 | 0.11 | 3.0 |
| `repo_segment_mix` | size tier × owner type × automation | 20 | 0.01 | 13.5 |
| `concentration` | week or period × entity × population | 60 | 0.01 | 35.9 |
| `issue_pr_links` | repository × issue number × PR number | 147,097 | 2.9 | 41.0 |
| `pr_lifecycle` | repository × PR number | 5,037,434 | 146.6 | 27.1 |
| `issue_pr_weekly` | week × author type | 42 | 0.01 | 9.4 |
| `repo_community_monthly` | month × repository with at least 5 contributors | 69,813 | 2.3 | 46.5 |

The gold layer occupies about 1.43 GB. Build times are from single runs. `repo_trajectory` was built in single-node mode; all other times are from the cluster run, during which the object-store gateway restarted twice and Spark retried the affected tasks. A later incremental run for September rebuilt the three daily tables in 116.7 s (37.7, 15.8 and 63.2 s) with unchanged row counts.

## 3. Q1 — Event volume and active repositories

| Event type | Events | Share | Bot share within type |
|---|---|---|---|
| Push | 53,898,419 | 63.20 % | 29.4 % |
| Create | 10,156,320 | 11.91 % | 14.7 % |
| PullRequest | 6,186,399 | 7.25 % | 33.8 % |
| IssueComment | 3,255,187 | 3.82 % | 50.2 % |
| Watch (star) | 2,919,987 | 3.42 % | 0 % |
| Delete | 2,095,225 | 2.46 % | 29.8 % |
| Issues | 1,793,404 | 2.10 % | 6.7 % |
| PullRequestReview | 1,781,045 | 2.09 % | 25.3 % |
| PullRequestReviewComment | 1,365,063 | 1.60 % | 34.4 % |
| Fork | 695,664 | 0.82 % | 0 % |
| Release | 477,370 | 0.56 % | 44.4 % |
| Public, Member, Gollum, CommitComment, Discussion | 656,269 | 0.77 % | — |

| Week (full weeks) | Events | Events per sampled hour | Active repositories | Contributors |
|---|---|---|---|---|
| 2025-07-07 | 6,426,084 | 153,000 | 1,475,297 | 798,461 |
| 2025-07-14 | 6,459,839 | 153,800 | 1,507,265 | 798,817 |
| 2025-07-21 | 6,436,769 | 153,300 | 1,490,804 | 791,365 |
| 2025-07-28 | 6,402,612 | 152,400 | 1,476,059 | 781,981 |
| 2025-08-04 | 6,430,331 | 153,100 | 1,476,429 | 771,887 |
| 2025-08-11 | 6,438,691 | 153,300 | 1,468,691 | 763,461 |
| 2025-08-18 | 6,535,679 | 155,600 | 1,512,521 | 773,986 |
| 2025-08-25 | 6,469,029 | 154,000 | 1,475,374 | 779,287 |
| 2025-09-01 | 6,559,071 | 156,200 | 1,534,538 | 778,381 |
| 2025-09-08 (3 low-coverage hours) | 6,188,963 | 147,400 | 1,496,501 | 774,551 |
| 2025-09-15 | 6,663,249 | 158,600 | 1,554,258 | 820,917 |
| 2025-09-22 | 6,773,653 | 161,300 | 1,557,556 | 820,074 |

| Month | Active repositories per day (mean) | Contributors per day (mean) | Non-bot share of events |
|---|---|---|---|
| July | 311,600 | 173,900 | 75.42 % |
| August | 304,600 | 164,900 | 72.78 % |
| September | 314,200 | 170,900 | 70.87 % |

The dataset contains 12,223,988 distinct repositories and 6,896,165 distinct accounts. Weekly active repositories rose from 1.48 million (week of 2025-07-07) to 1.56 million (week of 2025-09-22). The non-bot share of events fell in each month.

## 4. Q2 — Contributors and activity patterns

### 4.1 Unique contributors: exact and approximate

Daily HyperLogLog sketches (log₂K = 14) are stored in `daily_activity`. Week, month and period estimates are obtained by merging sketches, without rereading events.

| Period | Exact | HyperLogLog | Relative error |
|---|---|---|---|
| July | 2,240,184 | 2,224,616 | −0.70 % |
| August | 2,178,596 | 2,140,563 | −1.75 % |
| September | 2,229,209 | 2,217,706 | −0.52 % |
| Full period | 4,717,088 | 4,666,627 | −1.07 % |

| Grain | Values compared | Mean absolute error | Maximum absolute error |
|---|---|---|---|
| Day | 92 | 0.57 % | 1.83 % |
| Week | 14 | 0.57 % | 1.39 % |
| Month | 3 | 0.99 % | 1.75 % |
| Period | 1 | 1.07 % | 1.07 % |

### 4.2 Activity mix by owner type and automation

A repository is organisation-owned when its events carry an organisation, and bot-dominated when more than half of its events come from bots. Discussion combines issue comments and reviews.

| Owner | Automation | Repositories | Events | Push | PR opened | Issue opened | Discussion | Fork | Star |
|---|---|---|---|---|---|---|---|---|---|
| Organisation | bot-dominated | 269,905 | 4,852,173 | 54.9 % | 6.3 % | 0.7 % | 13.1 % | 0.11 % | 0.34 % |
| Organisation | human-dominated | 967,561 | 14,129,841 | 35.6 % | 5.6 % | 2.2 % | 24.6 % | 2.17 % | 8.11 % |
| User | bot-dominated | 619,835 | 17,176,612 | 77.0 % | 5.4 % | 0.3 % | 5.7 % | 0.02 % | 0.09 % |
| User | human-dominated | 10,366,687 | 49,121,726 | 67.1 % | 2.6 % | 1.8 % | 2.7 % | 0.77 % | 3.55 % |

Human-dominated organisation repositories have a lower push share and a discussion share about nine times that of human-dominated user repositories (24.6 % against 2.7 %).

### 4.3 Activity mix by repository size (events in the period)

| Events per repository | Repositories | Share of repositories | Share of events | Push | PR opened | Issue opened |
|---|---|---|---|---|---|---|
| 1 | 5,129,578 | 41.96 % | 6.01 % | 45.0 % | 1.4 % | 0.5 % |
| 2–10 | 6,090,038 | 49.82 % | 25.42 % | 60.6 % | 3.2 % | 0.7 % |
| 11–100 | 935,607 | 7.65 % | 27.89 % | 63.1 % | 5.9 % | 1.4 % |
| 101–1,000 | 64,156 | 0.52 % | 18.69 % | 57.5 % | 4.4 % | 3.2 % |
| > 1,000 | 4,609 | 0.04 % | 21.98 % | 76.2 % | 2.2 % | 1.5 % |

## 5. Q3 — Repository growth trajectories

`repo_weekly_growth` holds the weekly series of every repository (events, pushes, commits, pull requests, issues, comments, reviews, stars, forks, releases, contributors, cumulative stars and forks, week-over-week change).

**Trajectory classes.** Repositories with at least 100 stars in the 12 full weeks are classified by the first matching rule:

| Class | Rule | Repositories | Median stars | Median peak-week share | Median weeks with stars |
|---|---|---|---|---|---|
| burst | peak week holds ≥ 50 % of stars | 311 (12.8 %) | 191 | 0.64 | 8 |
| rising | weeks 7–12 ≥ 1.5 × weeks 1–6 | 331 (13.6 %) | 200 | 0.32 | 12 |
| declining | weeks 1–6 ≥ 1.5 × weeks 7–12 | 651 (26.7 %) | 186 | 0.25 | 12 |
| steady | all others | 1,144 (46.9 %) | 176 | 0.14 | 12 |

| Class | Largest examples (stars in full weeks) |
|---|---|
| burst | `9001/copyparty` (4,326), `permissionlesstech/bitchat` (3,238), `firecrawl/open-lovable` (2,927) |
| rising | `github/spec-kit` (3,844), `firecrawl/firecrawl` (2,666), `pathwaycom/pathway` (2,312) |
| declining | `OpenCut-app/OpenCut` (4,755), `n8n-io/n8n` (3,926), `google-gemini/gemini-cli` (3,521) |
| steady | `DigitalPlatDev/FreeDomain` (6,313), `langflow-ai/langflow` (6,228), `codecrafters-io/build-your-own-x` (4,321) |

## 6. Q4 — Concentration of activity

**Method.** For each week and for the whole period, entities are grouped by their event count. The Gini coefficient and top-k shares are computed exactly from this frequency distribution, which avoids a global sort of millions of entities. For one week, the results equal a direct sort-based computation to 9 decimal places.

| Entity | Population | Entities | Gini | Top 1 % share | Top 10 % share | Top 10 entities share |
|---|---|---|---|---|---|---|
| Account | all | 6,896,165 | 0.811 | 55.3 % | 75.7 % | 24.3 % |
| Account | non-bot | 6,889,451 | 0.742 | 39.0 % | 66.8 % | 2.5 % |
| Repository | all events | 12,223,988 | 0.755 | 45.6 % | 71.0 % | 1.9 % |
| Repository | non-bot events | 11,540,140 | 0.705 | 41.3 % | 65.7 % | 1.7 % |

| Entity | Population | Weekly Gini (full weeks) | Weekly top 1 % share |
|---|---|---|---|
| Account | all | 0.717 – 0.742 | 47.0 – 52.7 % |
| Account | non-bot | 0.625 – 0.644 | 30.7 – 33.9 % |
| Repository | all events | 0.642 – 0.654 | 32.1 – 35.2 % |
| Repository | non-bot events | 0.605 – 0.628 | 31.0 – 33.8 % |

| Account | Events | Share of all events |
|---|---|---|
| `github-actions[bot]` | 14,525,865 | 17.03 % |
| `dependabot[bot]` | 1,895,032 | 2.22 % |
| `pull[bot]` | 1,176,487 | 1.38 % |
| `renovate[bot]` | 1,017,026 | 1.19 % |
| `swa-runner-app[bot]` | 865,008 | 1.01 % |

Excluding bots lowers the share of the ten most active accounts from 24.3 % to 2.5 %. Some automated accounts do not carry the `[bot]` suffix (for example `Copilot`, 288,474 events) and are counted as non-bot.

## 7. Q5 — Issues and pull requests

### 7.1 Totals

| Author type | Issues opened | Issues closed | PRs opened | PRs closed | PRs merged | Merge rate | Issues opened per PR opened |
|---|---|---|---|---|---|---|---|
| All | 1,293,170 | 482,303 | 3,285,282 | 2,872,684 | 2,198,544 | 76.5 % | 0.39 |
| Non-bot | 1,215,643 | 454,300 | 2,019,007 | 1,840,388 | 1,449,064 | 78.7 % | 0.60 |
| Bot | 77,527 | 28,003 | 1,266,275 | 1,032,296 | 749,480 | 72.6 % | 0.06 |

Merge rate is merged pull requests divided by closed pull requests.

### 7.2 Time to merge

A closing event carries the creation time of the pull request, so each duration is exact although events are sampled. This table counts distinct pull requests seen as merged in any event, while the totals in 7.1 count merging close events, so the two merged counts differ by less than 0.1 %.

| Author | Merged PRs | 25th percentile | Median | 75th percentile | 90th percentile |
|---|---|---|---|---|---|
| Non-bot | 1,449,505 | 13 s | 2.4 min | 2.1 h | 52.6 h |
| Bot | 750,174 | 4 s | 6 s | 2.0 h | 39.1 h |

### 7.3 Outcome by author association (non-bot authors, closing observed)

| Association | Closed PRs | Merge rate | Median time to merge | Cross-repository | With an observed independent review |
|---|---|---|---|---|---|
| OWNER | 916,821 | 75.5 % | 22 s | 0.5 % | 7.0 % |
| CONTRIBUTOR | 361,689 | 85.2 % | 1.4 h | 34.6 % | 22.4 % |
| COLLABORATOR | 299,408 | 86.9 % | 5.8 min | 16.5 % | 15.7 % |
| NONE | 137,997 | 59.5 % | 3.2 h | 68.1 % | 14.6 % |
| MEMBER | 118,347 | 89.9 % | 1.3 h | 25.6 % | 22.9 % |

Review shares are lower bounds, because a review outside the sampled hours is not observed.

### 7.4 Issue-to-pull-request links

A link is a closing reference (`close`, `fix`, `resolve` and their inflections followed by `#number`) in a pull-request body or in a comment on a pull request.

| Referenced number | Links | Share |
|---|---|---|
| Observed as an issue | 70,726 | 48.1 % |
| Observed as a pull request | 1,461 | 1.0 % |
| Not observed in the sampled hours | 74,910 | 50.9 % |

2.62 % of pull requests (132,015 of 5,037,434) carry a link to a number that is not a pull request.

| Non-bot PRs with closing observed | PRs | Merge rate | Median time to merge |
|---|---|---|---|
| With a linked issue | 71,673 | 86.9 % | 2.6 h |
| Without a linked issue | 1,762,594 | 78.7 % | 2 min |

Linked pull requests are merged more often and take longer to merge. The comparison is descriptive; it does not control for repository or author.

## 8. Q6 — Temporal distribution and unusually fast growth

### 8.1 Hour of day and day of week

| Measure (events per sampled hour) | Minimum | Maximum |
|---|---|---|
| Non-bot, by hour of day (UTC) | 89,900 at 01:00 | 128,100 at 14:00 |
| Bot, by hour of day (UTC) | 33,400 at 14:00 | 64,100 at 01:00 |

| Day | Non-bot events per sampled hour | Bot events per sampled hour | Contributors per day (mean) |
|---|---|---|---|
| Monday | 113,600 | 45,800 | 178,600 |
| Tuesday | 117,300 | 41,200 | 185,900 |
| Wednesday | 117,600 | 40,100 | 186,100 |
| Thursday | 116,900 | 39,800 | 183,800 |
| Friday | 114,600 | 41,900 | 174,400 |
| Saturday | 106,300 | 41,600 | 140,700 |
| Sunday | 107,200 | 41,900 | 143,200 |

The day-of-week table excludes the two dates with low-coverage hours (2025-09-08 and 2025-09-11). On weekends, contributors per day are about 22 % lower than on weekdays and non-bot events per hour about 8 % lower.

### 8.2 Growth-anomaly rule

For repository *r*, week *w* and measure *x* (stars, contributors):

- baseline μ = mean of *x* over the 4 preceding full weeks, counting weeks without activity as zero;
- σ = standard deviation over the same weeks;
- z = (x − μ) / max(σ, √μ, 1).

The lower bound on the denominator (a Poisson-like floor) prevents very small or constant baselines from producing arbitrarily large scores. A repository-week is flagged when (stars ≥ 20 and z ≥ 4) or (contributors ≥ 10 and z ≥ 4). Weeks 2025-08-04 to 2025-09-22 are evaluated, because each has 4 full preceding weeks.

### 8.3 Results

| Item | Value |
|---|---|
| Repository-weeks evaluated | 12,075,868 (8,013,516 repositories) |
| Flagged repository-weeks | 2,813 (2,640 repositories) |
| Flagged by stars only / contributors only / both | 2,102 / 628 / 83 |
| Flagged with no non-bot activity in the baseline | 894 (31.8 %) |
| Flagged by stars with no contributor in that week | 785 (27.9 %) |
| Flagged per week | 308 to 431 |

| Week | Repository | Stars (baseline) | Contributors (baseline) |
|---|---|---|---|
| 2025-08-04 | `openai/gpt-oss` | 2,205 (0) | 21 (0) |
| 2025-09-15 | `Gar-b-age/CookLikeHOC` | 1,475 (7.3) | 36 (0.3) |
| 2025-09-01 | `github/spec-kit` | 898 (0.3) | 22 (0) |
| 2025-09-15 | `Alibaba-NLP/DeepResearch` | 881 (17) | 15 (1.3) |
| 2025-08-04 | `langchain-ai/open-swe` | 475 (3.8) | 12 (3.8) |

Established projects are flagged through the contributor condition, for example `ollama/ollama` in the week of 2025-08-04 (128 contributors against a baseline of 42.5) and `torvalds/linux` in the week of 2025-09-15 (121 against 20.8).

Two patterns require care when reading the list. Course repositories (for example `nus-cs2103-AY2526S1/ip`) show contributor surges that follow academic calendars. Star-only anomalies without any contributor activity (for example `OurSources/worldofpixels-server`, 914 stars) cannot be attributed to project activity from event data alone.

## 9. Q7 — Community Development Index

### 9.1 Motivation

Stars and event volume measure attention and workload. They do not show whether a project is supported by a broad group of people who share the work, interact with each other and return. The index measures these four properties.

### 9.2 Definition

For a repository and calendar month, using contributors only (bots excluded), with H contributors and e_i contribution events of contributor i:

| Component | Formula | Meaning |
|---|---|---|
| Breadth | min(1, ln H / ln 100) | number of people, with diminishing returns |
| Balance | (−Σ p_i ln p_i) / ln H, with p_i = e_i / Σ e | evenness of work (1 = equal shares) |
| Interaction | share of contributors with at least one interaction event | participation in discussion and review |
| Retention | contributors also active in the previous month / contributors of the previous month | continuity of the group |

**CDI** = mean of the four components, in [0, 1]. It is defined when H ≥ 5 in both the current and the previous month, so it exists for August and September. Share of newcomers and share of the most active contributor are stored as descriptive columns.

### 9.3 Computation

Events are aggregated to month × repository × account, joined to the same relation shifted by one month to identify returning contributors, and aggregated to month × repository. Entropy is computed in the same aggregation from Σ e_i and Σ e_i ln e_i.

### 9.4 Results

| Month | Repositories with H ≥ 5 | With CDI | Breadth | Balance | Interaction | Retention | Newcomer share |
|---|---|---|---|---|---|---|---|
| July | 24,826 | — | 0.45 | 0.80 | 0.60 | — | — |
| August | 22,312 | 13,790 | 0.45 | 0.79 | 0.61 | 0.49 | 0.60 |
| September | 22,675 | 12,956 | 0.45 | 0.80 | 0.59 | 0.50 | 0.62 |

CDI percentiles in September (10th, 25th, 50th, 75th, 90th): 0.47, 0.54, 0.61, 0.69, 0.75. Pairwise correlations between the four components lie between −0.14 and 0.10, so each component carries distinct information.

| Highest CDI in September (H ≥ 20) | H | CDI | Balance | Interaction | Retention |
|---|---|---|---|---|---|
| `Expensify/App` | 208 | 0.92 | 0.88 | 0.98 | 0.83 |
| `code-dot-org/code-dot-org` | 44 | 0.90 | 0.89 | 0.89 | 1.00 |
| `scylladb/scylladb` | 65 | 0.90 | 0.86 | 1.00 | 0.84 |
| `camunda/camunda` | 89 | 0.89 | 0.89 | 0.88 | 0.82 |
| `openjdk/jdk` | 182 | 0.89 | 0.90 | 0.95 | 0.70 |

| Largest communities in September | H | CDI | Interaction | Retention |
|---|---|---|---|---|
| `NixOS/nixpkgs` | 1,014 | 0.77 | 0.85 | 0.43 |
| `llvm/llvm-project` | 886 | 0.81 | 0.84 | 0.57 |
| `home-assistant/core` | 820 | 0.70 | 0.88 | 0.17 |
| `microsoft/vscode` | 630 | 0.60 | 0.50 | 0.09 |
| `anthropics/claude-code` | 516 | 0.68 | 0.71 | 0.06 |

### 9.5 Relation to the following month

Repositories with a CDI in August are grouped into quartiles and observed in September.

| August CDI quartile | Repositories | Median H (August) | Still H ≥ 5 in September | Mean September retention |
|---|---|---|---|---|
| 1 (lowest) | 3,448 | 7 | 64.3 % | 0.33 |
| 2 | 3,448 | 8 | 72.7 % | 0.41 |
| 3 | 3,447 | 9 | 80.2 % | 0.51 |
| 4 (highest) | 3,447 | 9 | 82.8 % | 0.66 |

| August size band | CDI half within band | Repositories | Still H ≥ 5 | Median H ratio September / August (survivors) |
|---|---|---|---|---|
| 5–9 | high | 4,165 | 68.0 % | 1.00 |
| 5–9 | low | 4,160 | 56.8 % | 1.13 |
| 10–29 | high | 2,257 | 96.1 % | 0.91 |
| 10–29 | low | 2,256 | 90.4 % | 0.86 |
| 30+ | high | 477 | 99.4 % | 0.94 |
| 30+ | low | 475 | 99.0 % | 0.84 |

### 9.6 Interpretation

- A higher index in August is associated with a higher probability of keeping an active community in September, also within the same size band. The difference is largest for small communities (11 percentage points for 5–9 contributors).
- The index is not a consistent predictor of growth in contributor numbers among surviving repositories.
- The rise of September retention across quartiles is partly expected, because retention is a component of the index and persists over time.

## 10. Validation

28 reconciliation and sanity checks pass, including: event totals of every aggregate table equal the silver count (85,280,352); star, fork, push, opened pull request, opened issue, commit and merged pull request totals equal silver; key uniqueness of `repo_daily_activity`, `pr_lifecycle` and `issue_pr_links`; repository counts of the segment and trajectory tables; independent recomputation of the Gini coefficient and top-1 % share; value ranges of concentration and community measures; and HyperLogLog error below 3 %.

## 11. Limitations

- Counts cover 25 % of the hours. Rare accounts and short-lived activity are under-observed. Distinct counts do not scale linearly with the sampling fraction.
- Monthly retention and review shares are lower bounds under sampling.
- Bot detection relies on the `[bot]` login suffix.
- A pull request is represented only if at least one of its pull-request events falls in a sampled hour.
- The observation window is 3 months; seasonal effects cannot be separated from trends.
- Event data record activity, not code quality or intent.
