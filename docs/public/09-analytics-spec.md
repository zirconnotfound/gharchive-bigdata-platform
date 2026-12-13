# Analytics Specification and Results

## 1. Scope and conventions

**Input.** 112,335,655 distinct GitHub events from 2025-06-01 to 2025-09-30, sampled at 6 hours per day (732 hourly archives). The hour offset rotates daily and restarts on 2025-07-01, so within June and within July–September every 4 consecutive days cover all 24 hours. All counts are counts observed in the sampled hours.

| Term | Definition |
|---|---|
| Bot | Account whose login ends with `[bot]` |
| Contributor | Non-bot account with at least one contribution event: Push, PullRequest, Issues, IssueComment, PullRequestReview, PullRequestReviewComment, CommitComment, Gollum or Release. Stars (Watch) and forks express interest and are excluded |
| Active repository | Repository with at least one event in the period |
| Week | ISO week starting Monday. 2025-05-26 (1 day) and 2025-09-29 (2 days) are partial weeks |
| Full week | 7 days, 42 sampled hours. There are 17 full weeks (2025-06-02 to 2025-09-28) |
| Low-coverage hour | Hourly file with fewer than 60 % of the median event count. There are 3, all in the week of 2025-09-08 |
| Interaction event | IssueComment, PullRequestReview, PullRequestReviewComment or CommitComment |

## 2. Gold layer

The job reads the silver Iceberg tables and writes the namespace `gold` (Spark 3.5.9, 3 executors × 2 cores, 1.4 GB heap + 0.9 GB overhead each).

**Incremental processing.** The three daily tables are partitioned by month. A run for a date range widens it to whole months and overwrites only those partitions. All other tables are derived over the whole period and replaced atomically. Each build appends row count and duration to `lake.ops.gold_runs`.

| Table | Grain | Rows | Size (MB) | Build time (s) |
|---|---|---|---|---|
| `daily_type_activity` | date × hour × event type × bot flag | 19,385 | 0.17 | 101.3 |
| `daily_activity` | date, with a HyperLogLog sketch of contributors | 122 | 0.89 | 57.6 |
| `repo_daily_activity` | date × repository | 37,841,541 | 788.6 | 291.1 |
| `week_coverage` | week | 19 | <0.01 | 20.7 |
| `contributor_weekly` | week × account | 19,526,588 | 243.8 | 136.3 |
| `period_contributors` | day, week, month and period | 146 | <0.01 | 45.7 |
| `repo_weekly_growth` | week × repository | 26,335,194 | 673.6 | 210.5 |
| `repo_trajectory` | repository with at least 100 stars | 3,656 | 0.12 | 58.1 |
| `growth_anomalies` | week × repository above threshold | 4,897 | 0.18 | 3.2 |
| `repo_segment_mix` | size tier × owner type × automation | 20 | 0.01 | 20.9 |
| `concentration` | week or period × entity × population | 80 | 0.01 | 48.5 |
| `issue_pr_links` | repository × issue number × PR number | 191,935 | 3.8 | 23.0 |
| `pr_lifecycle` | repository × PR number | 6,618,067 | 193.8 | 46.9 |
| `issue_pr_weekly` | week × author type | 57 | 0.01 | 14.8 |
| `repo_community_monthly` | month × repository with at least 5 contributors | 94,121 | 3.1 | 88.2 |

The gold layer occupies about 1.91 GB. Build times are from single runs: one full build of about 21 minutes, and a separate rebuild of `repo_trajectory`. An incremental run for September, measured when the tables held July–September, rebuilt the three daily tables in 116.7 s (37.7, 15.8 and 63.2 s) with unchanged row counts.

## 3. Q1 — Event volume and active repositories

| Event type | Events | Share | Bot share within type |
|---|---|---|---|
| Push | 70,720,972 | 62.96 % | 28.5 % |
| Create | 13,529,033 | 12.04 % | 14.2 % |
| PullRequest | 8,170,662 | 7.27 % | 32.3 % |
| IssueComment | 4,344,537 | 3.87 % | 50.2 % |
| Watch (star) | 3,870,053 | 3.45 % | 0 % |
| Delete | 2,790,215 | 2.48 % | 29.1 % |
| PullRequestReview | 2,376,408 | 2.12 % | 25.4 % |
| Issues | 2,329,760 | 2.07 % | 9.5 % |
| PullRequestReviewComment | 1,770,931 | 1.58 % | 34.1 % |
| Fork | 925,539 | 0.82 % | 0 % |
| Release | 632,085 | 0.56 % | 43.9 % |
| Public, Member, Gollum, CommitComment, Discussion | 875,460 | 0.78 % | — |

| Week (full weeks) | Events | Events per sampled hour | Active repositories | Contributors |
|---|---|---|---|---|
| 2025-06-02 | 6,159,571 | 146,700 | 1,471,016 | 814,991 |
| 2025-06-09 | 6,349,582 | 151,200 | 1,489,044 | 815,616 |
| 2025-06-16 | 6,355,926 | 151,300 | 1,484,914 | 812,079 |
| 2025-06-23 | 6,403,591 | 152,500 | 1,509,668 | 803,091 |
| 2025-06-30 | 6,397,322 | 152,300 | 1,498,679 | 790,797 |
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
| June | 310,400 | 175,500 | 75.92 % |
| July | 311,600 | 173,900 | 75.42 % |
| August | 304,600 | 164,900 | 72.78 % |
| September | 314,200 | 170,900 | 70.87 % |

The dataset contains 15,610,051 distinct repositories and 8,365,585 distinct accounts. Weekly active repositories rose from 1.47 million (week of 2025-06-02) to 1.56 million (week of 2025-09-22). The non-bot share of events fell in each month.

## 4. Q2 — Contributors and activity patterns

### 4.1 Unique contributors: exact and approximate

Daily HyperLogLog sketches (log₂K = 14) are stored in `daily_activity`. Week, month and period estimates are obtained by merging sketches, without rereading events.

| Period | Exact | HyperLogLog | Relative error |
|---|---|---|---|
| June | 2,239,982 | 2,265,636 | +1.15 % |
| July | 2,240,184 | 2,224,616 | −0.70 % |
| August | 2,178,596 | 2,140,563 | −1.75 % |
| September | 2,229,209 | 2,217,706 | −0.52 % |
| Full period | 5,757,457 | 5,762,266 | +0.08 % |

| Grain | Values compared | Mean absolute error | Maximum absolute error |
|---|---|---|---|
| Day | 122 | 0.58 % | 2.06 % |
| Week | 19 | 0.65 % | 1.39 % |
| Month | 4 | 1.03 % | 1.75 % |
| Period | 1 | 0.08 % | 0.08 % |

### 4.2 Activity mix by owner type and automation

A repository is organisation-owned when its events carry an organisation, and bot-dominated when more than half of its events come from bots. Discussion combines issue comments and reviews.

| Owner | Automation | Repositories | Events | Push | PR opened | Issue opened | Discussion | Fork | Star |
|---|---|---|---|---|---|---|---|---|---|
| Organisation | bot-dominated | 335,823 | 6,324,580 | 55.1 % | 6.1 % | 0.6 % | 13.0 % | 0.12 % | 0.35 % |
| Organisation | human-dominated | 1,171,585 | 18,840,209 | 35.8 % | 5.7 % | 2.2 % | 24.5 % | 2.15 % | 8.04 % |
| User | bot-dominated | 687,475 | 21,982,813 | 76.3 % | 5.3 % | 0.6 % | 6.1 % | 0.02 % | 0.10 % |
| User | human-dominated | 13,415,168 | 65,188,053 | 67.1 % | 2.6 % | 1.6 % | 2.6 % | 0.78 % | 3.55 % |

Human-dominated organisation repositories have a lower push share and a discussion share about nine times that of human-dominated user repositories (24.5 % against 2.6 %).

### 4.3 Activity mix by repository size (events in the period)

| Events per repository | Repositories | Share of repositories | Share of events | Push | PR opened | Issue opened |
|---|---|---|---|---|---|---|
| 1 | 6,476,690 | 41.49 % | 5.77 % | 44.6 % | 1.3 % | 0.5 % |
| 2–10 | 7,852,687 | 50.31 % | 24.89 % | 60.7 % | 3.0 % | 0.6 % |
| 11–100 | 1,185,539 | 7.59 % | 27.34 % | 63.5 % | 5.8 % | 1.4 % |
| 101–1,000 | 88,266 | 0.57 % | 18.71 % | 56.1 % | 4.8 % | 3.0 % |
| > 1,000 | 6,869 | 0.04 % | 23.30 % | 74.8 % | 2.3 % | 1.5 % |

## 5. Q3 — Repository growth trajectories

`repo_weekly_growth` holds the weekly series of every repository (events, pushes, commits, pull requests, issues, comments, reviews, stars, forks, releases, contributors, cumulative stars and forks, week-over-week change).

**Trajectory classes.** Repositories with at least 100 stars in the 17 full weeks are classified by the first matching rule. The two halves compared are the first 8 and the last 8 full weeks; the middle week belongs to neither.

| Class | Rule | Repositories | Median stars | Median peak-week share | Median weeks with stars |
|---|---|---|---|---|---|
| burst | peak week holds ≥ 50 % of stars | 417 (11.4 %) | 172 | 0.65 | 8 |
| rising | last 8 weeks ≥ 1.5 × first 8 weeks | 588 (16.1 %) | 194 | 0.28 | 17 |
| declining | first 8 weeks ≥ 1.5 × last 8 weeks | 918 (25.1 %) | 179 | 0.21 | 17 |
| steady | all others | 1,733 (47.4 %) | 179 | 0.11 | 17 |

| Class | Largest examples (stars in full weeks) |
|---|---|
| burst | `google-gemini/gemini-cli` (11,234), `9001/copyparty` (4,338), `permissionlesstech/bitchat` (3,240) |
| rising | `github/spec-kit` (3,844), `firecrawl/firecrawl` (3,175), `pathwaycom/pathway` (2,688) |
| declining | `sindresorhus/awesome` (6,708), `n8n-io/n8n` (5,988), `OpenCut-app/OpenCut` (5,805) |
| steady | `langflow-ai/langflow` (8,509), `DigitalPlatDev/FreeDomain` (7,529), `codecrafters-io/build-your-own-x` (6,381) |

## 6. Q4 — Concentration of activity

**Method.** For each week and for the whole period, entities are grouped by their event count. The Gini coefficient and top-k shares are computed exactly from this frequency distribution, which avoids a global sort of millions of entities. For one week, the results equal a direct sort-based computation to 9 decimal places.

| Entity | Population | Entities | Gini | Top 1 % share | Top 10 % share | Top 10 entities share |
|---|---|---|---|---|---|---|
| Account | all | 8,365,585 | 0.816 | 55.1 % | 76.1 % | 23.7 % |
| Account | non-bot | 8,358,105 | 0.751 | 39.4 % | 67.6 % | 2.6 % |
| Repository | all events | 15,610,051 | 0.760 | 46.4 % | 71.7 % | 1.8 % |
| Repository | non-bot events | 14,850,432 | 0.711 | 42.0 % | 66.4 % | 1.8 % |

| Entity | Population | Weekly Gini (full weeks) | Weekly top 1 % share |
|---|---|---|---|
| Account | all | 0.707 – 0.742 | 45.5 – 52.7 % |
| Account | non-bot | 0.619 – 0.644 | 29.4 – 33.9 % |
| Repository | all events | 0.633 – 0.654 | 30.4 – 35.2 % |
| Repository | non-bot events | 0.605 – 0.628 | 29.9 – 33.8 % |

| Account | Events | Share of all events |
|---|---|---|
| `github-actions[bot]` | 18,573,101 | 16.53 % |
| `dependabot[bot]` | 2,442,623 | 2.17 % |
| `pull[bot]` | 1,434,467 | 1.28 % |
| `renovate[bot]` | 1,344,403 | 1.20 % |
| `swa-runner-app[bot]` | 1,181,580 | 1.05 % |

Excluding bots lowers the share of the ten most active accounts from 23.7 % to 2.6 %. Some automated accounts do not carry the `[bot]` suffix (for example `Copilot`, 353,133 events) and are counted as non-bot.

## 7. Q5 — Issues and pull requests

### 7.1 Totals

| Author type | Issues opened | Issues closed | PRs opened | PRs closed | PRs merged | Merge rate | Issues opened per PR opened |
|---|---|---|---|---|---|---|---|
| All | 1,653,490 | 651,530 | 4,327,498 | 3,806,629 | 2,911,207 | 76.5 % | 0.38 |
| Non-bot | 1,494,155 | 608,433 | 2,726,327 | 2,494,327 | 1,960,151 | 78.6 % | 0.55 |
| Bot | 159,335 | 43,097 | 1,601,171 | 1,312,302 | 951,056 | 72.5 % | 0.10 |

Merge rate is merged pull requests divided by closed pull requests.

### 7.2 Time to merge

A closing event carries the creation time of the pull request, so each duration is exact although events are sampled. This table counts distinct pull requests seen as merged in any event, while the totals in 7.1 count merging close events, so the two merged counts differ by less than 0.1 %.

| Author | Merged PRs | 25th percentile | Median | 75th percentile | 90th percentile |
|---|---|---|---|---|---|
| Non-bot | 1,962,911 | 13 s | 2.2 min | 2.0 h | 53.0 h |
| Bot | 952,897 | 4 s | 7 s | 2.6 h | 41.7 h |

### 7.3 Outcome by author association (non-bot authors, closing observed)

| Association | Closed PRs | Merge rate | Median time to merge | Cross-repository | With an observed independent review |
|---|---|---|---|---|---|
| OWNER | 1,252,810 | 75.2 % | 22 s | 0.5 % | 7.3 % |
| CONTRIBUTOR | 480,972 | 85.2 % | 1.5 h | 35.0 % | 22.7 % |
| COLLABORATOR | 408,446 | 87.2 % | 5.3 min | 16.4 % | 15.9 % |
| NONE | 183,127 | 59.6 % | 3.4 h | 68.8 % | 14.7 % |
| MEMBER | 159,116 | 90.2 % | 1.2 h | 25.8 % | 23.1 % |

Review shares are lower bounds, because a review outside the sampled hours is not observed.

### 7.4 Issue-to-pull-request links

A link is a closing reference (`close`, `fix`, `resolve` and their inflections followed by `#number`) in a pull-request body or in a comment on a pull request.

| Referenced number | Links | Share |
|---|---|---|
| Observed as an issue | 93,253 | 48.6 % |
| Observed as a pull request | 2,033 | 1.1 % |
| Not observed in the sampled hours | 96,649 | 50.4 % |

2.58 % of pull requests (170,953 of 6,618,067) carry a link to a number that is not a pull request.

| Non-bot PRs with closing observed | PRs | Merge rate | Median time to merge |
|---|---|---|---|
| With a linked issue | 93,711 | 87.2 % | 2.8 h |
| Without a linked issue | 2,390,765 | 78.6 % | 1.9 min |

Linked pull requests are merged more often and take longer to merge. The comparison is descriptive; it does not control for repository or author.

## 8. Q6 — Temporal distribution and unusually fast growth

### 8.1 Hour of day and day of week

| Measure (events per sampled hour) | Minimum | Maximum |
|---|---|---|
| Non-bot, by hour of day (UTC) | 89,900 at 01:00 | 128,800 at 14:00 |
| Bot, by hour of day (UTC) | 32,300 at 14:00 | 62,800 at 01:00 |

| Day | Non-bot events per sampled hour | Bot events per sampled hour | Contributors per day (mean) |
|---|---|---|---|
| Monday | 114,000 | 44,000 | 180,900 |
| Tuesday | 117,400 | 40,300 | 187,300 |
| Wednesday | 118,100 | 38,700 | 188,100 |
| Thursday | 117,300 | 38,300 | 185,100 |
| Friday | 115,000 | 40,400 | 175,800 |
| Saturday | 106,100 | 40,400 | 141,400 |
| Sunday | 107,300 | 40,200 | 144,300 |

The day-of-week table excludes the two dates with low-coverage hours (2025-09-08 and 2025-09-11). On weekends, contributors per day are about 22 % lower than on weekdays and non-bot events per hour about 8 % lower.

### 8.2 Growth-anomaly rule

For repository *r*, week *w* and measure *x* (stars, contributors):

- baseline μ = mean of *x* over the 4 preceding full weeks, counting weeks without activity as zero;
- σ = standard deviation over the same weeks;
- z = (x − μ) / max(σ, √μ, 1).

The lower bound on the denominator (a Poisson-like floor) prevents very small or constant baselines from producing arbitrarily large scores. A repository-week is flagged when (stars ≥ 20 and z ≥ 4) or (contributors ≥ 10 and z ≥ 4). Weeks 2025-06-30 to 2025-09-22 are evaluated, because each has 4 full preceding weeks.

### 8.3 Results

| Item | Value |
|---|---|
| Repository-weeks evaluated | 19,523,972 (12,091,230 repositories) |
| Flagged repository-weeks | 4,897 (4,496 repositories) |
| Flagged by stars only / contributors only / both | 3,722 / 1,031 / 144 |
| Flagged with no non-bot activity in the baseline | 1,648 (33.7 %) |
| Flagged by stars with no contributor in that week | 1,453 (29.7 %) |
| Flagged per week | 311 to 537 |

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

**CDI** = mean of the four components, in [0, 1]. It is defined when H ≥ 5 in both the current and the previous month, so it exists for July, August and September. Share of newcomers and share of the most active contributor are stored as descriptive columns.

### 9.3 Computation

Events are aggregated to month × repository × account, joined to the same relation shifted by one month to identify returning contributors, and aggregated to month × repository. Entropy is computed in the same aggregation from Σ e_i and Σ e_i ln e_i.

### 9.4 Results

| Month | Repositories with H ≥ 5 | With CDI | Breadth | Balance | Interaction | Retention | Newcomer share |
|---|---|---|---|---|---|---|---|
| June | 24,308 | — | 0.45 | 0.80 | 0.59 | — | — |
| July | 24,826 | 13,884 | 0.45 | 0.80 | 0.60 | 0.52 | 0.62 |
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

28 reconciliation and sanity checks pass, including: event totals of every aggregate table equal the silver count (112,335,655); star, fork, push, opened pull request, opened issue, commit and merged pull request totals equal silver; key uniqueness of `repo_daily_activity`, `pr_lifecycle` and `issue_pr_links`; repository counts of the segment and trajectory tables; independent recomputation of the Gini coefficient and top-1 % share; value ranges of concentration and community measures; and HyperLogLog error below 3 %.

## 11. Limitations

- Counts cover 25 % of the hours. Rare accounts and short-lived activity are under-observed. Distinct counts do not scale linearly with the sampling fraction.
- Monthly retention and review shares are lower bounds under sampling.
- Bot detection relies on the `[bot]` login suffix.
- A pull request is represented only if at least one of its pull-request events falls in a sampled hour.
- The observation window is 4 months; seasonal effects cannot be separated from trends.
- Event data record activity, not code quality or intent.
