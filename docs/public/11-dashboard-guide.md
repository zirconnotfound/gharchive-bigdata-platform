# Dashboard Guide

## 1. Access

| Item | Value |
|---|---|
| Tool | Apache Superset 6.1.0 |
| Address | `http://localhost:8088` |
| User | `admin` |
| Password | value of `SUPERSET_ADMIN_PASSWORD` in `data/secrets/superset.env` (generated at first deployment) |
| Data source | `Lakehouse (Trino)`: Trino catalog `lake`, schema `gold`; data-modification statements are disabled |
| Start command | `make serve` |

| Dashboard | Address | Questions answered |
|---|---|---|
| GitHub Ecosystem Overview | `/superset/dashboard/ecosystem-overview/` | Volume and mix of activity, active repositories and contributors, temporal distribution, concentration, issue and pull-request behaviour |
| Repositories and Community | `/superset/dashboard/repository-community/` | Unusual growth, star trajectories, the weekly history of a chosen repository, community development, repository segments |

## 2. Data flow

```mermaid
flowchart LR
  S[(silver tables)] -->|Spark batch| G[(gold tables)]
  G --> T[Trino]
  T --> SS[Superset datasets<br/>6 physical, 7 virtual]
  SS --> D[2 dashboards<br/>24 charts, 4 filters]
```

All charts read gold tables. Virtual datasets join, filter or label gold rows; the only aggregations they add are the hourly sum behind the heat map and the community-index histogram.

## 3. Reading rules

- The source data covers **6 sampled hours per day**. Counts describe the sampled hours, not complete days or weeks.
- **Human** excludes accounts whose login ends in `[bot]`. Automated accounts without that suffix are counted as human.
- A **contributor** performed at least one push, pull-request, issue, comment, review, wiki or release event. Stars and forks do not count.
- Weekly charts show full weeks only.
- Times are UTC.

## 4. GitHub Ecosystem Overview

**Filter — Period.** Restricts all time-series charts and the weekday-hour heat map to a date range. The four headline figures always cover the whole dataset.

| Chart | Content | Dataset |
|---|---|---|
| Events observed | deduplicated events | `daily_activity` |
| Unique human contributors | exact distinct count over the period | `period_contributors` |
| Active repositories | repositories with at least one event | `repo_segment_mix` |
| Automated-account share | share of events from `[bot]` accounts | `daily_activity` |
| Daily events: human and automated accounts | stacked daily volume | `daily_type_activity` |
| Daily events by event type | stacked daily volume per event type | `daily_type_activity` |
| Daily active repositories and contributors | two daily series | `daily_activity` |
| Mean events per sampled hour by weekday and hour | heat map; each cell is the mean over the sampled dates that include the hour | `v_hourly_activity` |
| Weekly concentration: Gini coefficient | inequality of events across contributors and repositories, all and human-only | `v_concentration_week` |
| Weekly concentration: share of the top 1 % | share of events held by the most active 1 % | `v_concentration_week` |
| Pull requests and issues per week | opened and merged pull requests, opened issues, human authors | `v_issue_pr_weekly` |
| Pull-request merge rate by author type | merged ÷ closed | `v_issue_pr_weekly` |
| Median minutes from opening to merge | median over pull requests merged in the week | `v_issue_pr_weekly` |

## 5. Repositories and Community

| Filter | Applies to | Default |
|---|---|---|
| Week | Growth watch list | latest week with a detection |
| Repository | the three *Selected repository* charts | most-starred repository among those with at least 20 monthly contributors |
| Month | Community Development Index ranking | latest month with an index value |

| Chart | Content | Dataset |
|---|---|---|
| Growth watch list | repository-weeks flagged for unusual growth, ranked by score; searchable table | `v_growth_watch` |
| Growth anomalies per week by signal | number of flagged repository-weeks: stars, contributors, or both | `growth_anomalies` |
| Star-growth trajectory classes | steady, declining, rising, burst; repositories with at least 100 stars | `repo_trajectory` |
| Repositories by stars and trajectory | per-repository stars, peak share and half-period totals | `repo_trajectory` |
| Selected repository: weekly stars and forks | weekly series | `v_repo_weekly` |
| Selected repository: weekly human contributors | weekly series | `v_repo_weekly` |
| Selected repository: weekly pull requests and issues | opened, merged, closed | `v_repo_weekly` |
| Community Development Index ranking | index and components for repositories with at least 20 contributors in the month | `v_community` |
| Community Development Index distribution | histogram per month, bin width 0.05 | `v_community_distribution` |
| Community components by month | mean of breadth, balance, interaction and retention | `v_community` |
| Repository activity segments | size tier × owner type × automation | `repo_segment_mix` |

**Interpretation limits**
- A growth signal marks a statistical deviation from the repository's own history. A star-only signal can result from promotion or artificial starring and requires manual review.
- The *Repository* filter lists repositories with at least 100 stars in full weeks.
- A week without any event for a repository has no row, so a series can skip that week.
- The community index requires a previous month, so the first month of the dataset has no value.

## 6. Definition and maintenance

Datasets, charts, filters and layout are declared in `superset/provision.py` and applied through the Superset REST API. Applying the file again updates the existing objects. An export of both dashboards in the Superset import format is stored in `superset/dashboards_export.zip`.

## 7. Verification

`make dashboard-check` opens the dashboards in a headless Chromium browser, records every chart data request and saves a screenshot of each page. The check fails if a chart returns an error, returns no row, does not load, or if the one-week period filter does not reduce the daily charts to seven days.

| Page | Charts loaded without error | Time until all chart data arrived |
|---|---|---|
| Ecosystem overview | 13 of 13 | 5.5 s |
| Ecosystem overview, one-week filter | 13 of 13 (three daily charts return 7 rows) | 4.1 s |
| Repositories and community | 11 of 11 | 7.6 s |

Times are single measurements on the full dataset with one Trino worker.
