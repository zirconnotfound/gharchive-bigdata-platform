"""Print the headline results of the gold layer as Markdown-like tables (source of the analytics results).

Usage: report_gold.py [--namespace gold]
"""
from __future__ import annotations

import argparse

from pyspark.sql import Window, functions as F

from bdsp.common import spark_session


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--namespace", default="gold")
    ns = f"lake.{ap.parse_args().namespace}"
    s = spark_session("report-gold")

    def show(title: str, sql: str) -> None:
        df = s.sql(sql.replace("$g", ns))
        print(f"\n=== {title}")
        print("|".join(df.columns))
        for r in df.collect():
            print("|".join("" if v is None else (f"{v:.4g}" if isinstance(v, float) else str(v)) for v in r))

    show("event types", """
        SELECT event_type, sum(events) events, round(100*sum(events)/sum(sum(events)) OVER (),2) pct,
               round(100*sum(IF(is_bot, events, 0))/sum(events),1) bot_pct
        FROM $g.daily_type_activity GROUP BY 1 ORDER BY 2 DESC""")
    show("weekly", """
        SELECT w.week_start, w.days, w.sampled_hours, w.low_coverage_hours, w.events,
               round(w.events/w.sampled_hours) events_per_hour, r.active_repos, p.contributors_exact, p.contributors_hll
        FROM $g.week_coverage w
        JOIN (SELECT week_start, count(*) active_repos FROM $g.repo_weekly_growth GROUP BY 1) r USING (week_start)
        JOIN $g.period_contributors p ON p.grain='week' AND p.period_start=w.week_start
        ORDER BY 1""")
    show("daily active by month", """
        SELECT date_format(activity_date,'yyyy-MM') month, count(*) days, round(avg(active_repos)) avg_daily_repos,
               round(avg(human_active_repos)) avg_daily_human_repos, round(avg(actors)) avg_daily_actors,
               round(avg(contributors)) avg_daily_human_contributors,
               round(100*sum(human_events)/sum(events),2) human_event_pct
        FROM $g.daily_activity GROUP BY 1 ORDER BY 1""")
    show("contributors month and period", """
        SELECT grain, period_start, contributors_exact, contributors_hll, round(100*hll_rel_error,3) err_pct
        FROM $g.period_contributors WHERE grain IN ('month','period') ORDER BY 1,2""")
    show("hll error by grain", """
        SELECT grain, count(*) n, round(100*avg(abs(hll_rel_error)),3) mean_abs_pct,
               round(100*max(abs(hll_rel_error)),3) max_abs_pct FROM $g.period_contributors GROUP BY 1 ORDER BY 1""")
    show("segment mix", "SELECT * FROM $g.repo_segment_mix ORDER BY size_tier, owner_type, automation")
    show("segment by tier", """
        SELECT size_tier, sum(repos) repos, round(100*sum(repos)/sum(sum(repos)) OVER (),2) repo_pct, sum(events) events,
               round(100*sum(events)/sum(sum(events)) OVER (),2) event_pct, round(100*sum(pushes)/sum(events),1) push_pct,
               round(100*sum(prs_opened)/sum(events),1) pr_open_pct, round(100*sum(issues_opened)/sum(events),1) issue_open_pct,
               round(100*sum(forks)/sum(events),2) fork_pct, round(100*sum(stars)/sum(events),2) star_pct
        FROM $g.repo_segment_mix GROUP BY 1 ORDER BY 1""")
    show("segment by owner", """
        SELECT owner_type, automation, sum(repos) repos, sum(events) events, round(100*sum(pushes)/sum(events),1) push_pct,
               round(100*sum(prs_opened)/sum(events),1) pr_open_pct, round(100*sum(issues_opened)/sum(events),1) issue_open_pct,
               round(100*sum(issue_comments+reviews)/sum(events),1) discussion_pct,
               round(100*sum(forks)/sum(events),2) fork_pct, round(100*sum(stars)/sum(events),2) star_pct
        FROM $g.repo_segment_mix GROUP BY 1,2 ORDER BY 1,2""")
    show("concentration period", """
        SELECT entity, population, entities, events, gini, top1pct_share, top10pct_share, top10_share, max_events
        FROM $g.concentration WHERE grain='period' ORDER BY 1,2""")
    show("concentration weekly range (full weeks)", """
        SELECT c.entity, c.population, min(gini) gini_min, max(gini) gini_max, min(top1pct_share) top1_min,
               max(top1pct_share) top1_max, min(top10_share) top10_min, max(top10_share) top10_max
        FROM $g.concentration c JOIN $g.week_coverage w ON c.period_start=w.week_start
        WHERE c.grain='week' AND w.is_full_week GROUP BY 1,2 ORDER BY 1,2""")
    show("issue pr totals", """
        SELECT author_type, sum(issues_opened) issues_opened, sum(issues_closed) issues_closed, sum(prs_opened) prs_opened,
               sum(prs_closed) prs_closed, sum(prs_merged) prs_merged, sum(prs_merged)/sum(prs_closed) merge_rate,
               sum(issues_opened)/sum(prs_opened) issue_to_pr
        FROM $g.issue_pr_weekly GROUP BY 1 ORDER BY 1""")
    show("time to merge", """
        SELECT IF(author_is_bot,'bot','human') author, count(*) merged_prs,
               percentile_approx(hours_to_merge, array(0.25,0.5,0.75,0.9), 10000) q
        FROM $g.pr_lifecycle WHERE merged GROUP BY 1 ORDER BY 1""")
    show("merge by association (human, closed observed)", """
        SELECT author_association, count(*) closed_prs, avg(CAST(merged AS int)) merge_rate,
               percentile_approx(hours_to_merge, 0.5, 10000) median_h,
               avg(CAST(is_cross_repo AS int)) cross_repo_share, avg(CAST(independent_reviewers>0 AS int)) reviewed_share
        FROM $g.pr_lifecycle WHERE closed_observed AND NOT author_is_bot GROUP BY 1 ORDER BY 2 DESC""")
    show("merge by linked issue (human, closed observed)", """
        SELECT linked_issues>0 linked, count(*) closed_prs, avg(CAST(merged AS int)) merge_rate,
               percentile_approx(hours_to_merge, 0.5, 10000) median_h
        FROM $g.pr_lifecycle WHERE closed_observed AND NOT author_is_bot GROUP BY 1 ORDER BY 1""")
    show("links", """
        SELECT target_kind, concat_ws('+', sources) src, count(*) links, avg(CAST(coalesce(pr_merged,false) AS int)) merged_share,
               avg(CAST(issue_state='closed' AS int)) issue_closed_share
        FROM $g.issue_pr_links GROUP BY 1,2 ORDER BY 1,2""")
    show("linked share of PRs", """
        SELECT count(*) prs, sum(CAST(linked_issues>0 AS int)) linked, avg(CAST(linked_issues>0 AS int)) share
        FROM $g.pr_lifecycle""")
    show("hour of day (events per sampled hour)", """
        SELECT event_hour, round(sum(IF(NOT is_bot, events,0))/count(DISTINCT activity_date)) human,
               round(sum(IF(is_bot, events,0))/count(DISTINCT activity_date)) bot, count(DISTINCT activity_date) days
        FROM $g.daily_type_activity GROUP BY 1 ORDER BY 1""")
    show("weekday (events per sampled hour)", """
        SELECT date_format(activity_date,'E') wd, dayofweek(activity_date) n, count(*) days,
               round(sum(human_events)/sum(sampled_hours)) human, round(sum(events-human_events)/sum(sampled_hours)) bot,
               round(avg(contributors)) avg_contributors
        FROM $g.daily_activity WHERE activity_date NOT IN (DATE'2025-09-08', DATE'2025-09-11') GROUP BY 1,2 ORDER BY 2""")
    show("anomalies by week", """
        SELECT week_start, count(*) n, sum(CAST(signal='stars' AS int)) stars, sum(CAST(signal='contributors' AS int)) contributors,
               sum(CAST(signal='stars+contributors' AS int)) both, sum(CAST(no_prior_activity AS int)) no_prior
        FROM $g.growth_anomalies GROUP BY 1 ORDER BY 1""")
    show("anomaly eligible rows", """
        SELECT count(*) eligible_repo_weeks, count(DISTINCT repo_id) repos FROM $g.repo_weekly_growth
        WHERE stars_z IS NOT NULL""")
    show("top anomalies by stars", """
        SELECT week_start, repo_name, signal, stars, round(stars_baseline,1) base_stars, round(stars_z,1) z,
               human_contributors, round(human_contributors_baseline,1) base_c, no_prior_activity
        FROM $g.growth_anomalies ORDER BY stars DESC LIMIT 15""")
    show("top anomalies by contributors", """
        SELECT week_start, repo_name, signal, human_contributors, round(human_contributors_baseline,1) base_c,
               round(human_contributors_z,1) z, stars, human_events, no_prior_activity
        FROM $g.growth_anomalies WHERE signal<>'stars' ORDER BY human_contributors DESC LIMIT 15""")
    show("top anomalies with prior activity", """
        SELECT week_start, repo_name, signal, stars, round(stars_baseline,1) base_stars, human_contributors,
               round(human_contributors_baseline,1) base_c, round(score,1) score
        FROM $g.growth_anomalies WHERE NOT no_prior_activity AND signal='stars+contributors' ORDER BY score DESC LIMIT 10""")
    show("top repos by stars", """
        SELECT repo_id, max_by(repo_name, week_start) repo, sum(stars) stars, sum(forks) forks, sum(human_events) human_events,
               sum(commits) commits, count(*) weeks
        FROM $g.repo_weekly_growth GROUP BY 1 ORDER BY 3 DESC LIMIT 10""")
    show("trajectory of top 5 starred (weekly stars)", """
        WITH t AS (SELECT repo_id FROM $g.repo_weekly_growth GROUP BY 1 ORDER BY sum(stars) DESC LIMIT 5)
        SELECT max_by(repo_name, week_start) repo,
               concat_ws(',', transform(array_sort(collect_list(struct(week_idx, stars))), x -> x.stars)) weekly_stars
        FROM $g.repo_weekly_growth WHERE repo_id IN (SELECT repo_id FROM t) GROUP BY repo_id""")
    show("trajectory patterns", """
        SELECT pattern, count(*) repos, sum(stars) stars, percentile_approx(stars,0.5) med_stars,
               percentile_approx(peak_share,0.5,10000) med_peak_share, percentile_approx(weeks_with_stars,0.5) med_weeks
        FROM $g.repo_trajectory GROUP BY 1 ORDER BY 2 DESC""")
    show("trajectory examples", """
        SELECT pattern, repo_name, stars, first_half_stars, second_half_stars, peak_share, peak_week_idx
        FROM (SELECT *, row_number() OVER (PARTITION BY pattern ORDER BY stars DESC) rn FROM $g.repo_trajectory)
        WHERE rn <= 3 ORDER BY pattern, rn""")
    show("top actors", """
        SELECT max_by(actor_login, week_start) actor, max(is_bot) is_bot, sum(events) events,
               round(100*sum(events)/(SELECT sum(events) FROM $g.contributor_weekly),2) pct
        FROM $g.contributor_weekly GROUP BY actor_id ORDER BY events DESC LIMIT 8""")
    show("table sizes", """
        SELECT 'repo_daily_activity' t, count(*) files, sum(file_size_in_bytes) bytes FROM $g.repo_daily_activity.files""")
    show("cdi distribution", """
        SELECT month, count(*) repos_ge5, count(cdi) eligible, avg(breadth) breadth, avg(balance) balance,
               avg(interaction) interaction, avg(retention) retention, avg(newcomer_share) newcomer,
               percentile_approx(cdi, array(0.1,0.25,0.5,0.75,0.9), 10000) cdi_q
        FROM $g.repo_community_monthly GROUP BY 1 ORDER BY 1""")
    show("top cdi september (>=20 contributors)", """
        SELECT repo_name, contributors, prev_contributors, cdi, breadth, balance, interaction, retention, top_contributor_share
        FROM $g.repo_community_monthly WHERE month=DATE'2025-09-01' AND contributors>=20 AND cdi IS NOT NULL
        ORDER BY cdi DESC LIMIT 15""")
    show("largest communities september", """
        SELECT repo_name, contributors, cdi, breadth, balance, interaction, retention, top_contributor_share
        FROM $g.repo_community_monthly WHERE month=DATE'2025-09-01' ORDER BY contributors DESC LIMIT 15""")
    show("validation: august cdi quartile vs september outcome", """
        WITH a AS (SELECT repo_id, cdi, contributors, ntile(4) OVER (ORDER BY cdi) q FROM $g.repo_community_monthly
                   WHERE month=DATE'2025-08-01' AND cdi IS NOT NULL),
             b AS (SELECT repo_id, contributors c9, retention r9 FROM $g.repo_community_monthly WHERE month=DATE'2025-09-01')
        SELECT q, count(*) repos, min(cdi) cdi_min, max(cdi) cdi_max, percentile_approx(contributors,0.5) med_aug_contrib,
               avg(CAST(c9 IS NOT NULL AS int)) still_ge5_share,
               percentile_approx(coalesce(c9,0)/contributors, 0.5) med_ratio_if_zero_filled,
               percentile_approx(c9/contributors, 0.5) med_ratio_survivors, avg(r9) mean_sep_retention
        FROM a LEFT JOIN b USING (repo_id) GROUP BY q ORDER BY q""")
    show("validation by size band", """
        WITH a AS (SELECT repo_id, cdi, IF(contributors<10,'a: 5-9',IF(contributors<30,'b: 10-29','c: 30+')) band, contributors
                   FROM $g.repo_community_monthly WHERE month=DATE'2025-08-01' AND cdi IS NOT NULL),
             m AS (SELECT band, percentile_approx(cdi,0.5,10000) med FROM a GROUP BY band),
             b AS (SELECT repo_id, contributors c9 FROM $g.repo_community_monthly WHERE month=DATE'2025-09-01')
        SELECT a.band, IF(a.cdi>=m.med,'high','low') cdi_half, count(*) repos, avg(CAST(c9 IS NOT NULL AS int)) still_ge5_share,
               percentile_approx(c9/contributors, 0.5) med_ratio_survivors
        FROM a JOIN m USING (band) LEFT JOIN b USING (repo_id) GROUP BY 1,2 ORDER BY 1,2""")
    show("component correlation (september)", """
        SELECT corr(breadth,balance) breadth_balance, corr(breadth,interaction) breadth_interaction,
               corr(breadth,retention) breadth_retention, corr(balance,interaction) balance_interaction,
               corr(balance,retention) balance_retention, corr(interaction,retention) interaction_retention
        FROM $g.repo_community_monthly WHERE month=DATE'2025-09-01' AND cdi IS NOT NULL""")
    show("run times", """
        SELECT table_name, rows, seconds FROM lake.ops.gold_runs WHERE namespace='gold' ORDER BY run_ts""")
    s.stop()


if __name__ == "__main__":
    main()
