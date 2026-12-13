"""Reconciliation and sanity checks of the gold layer against silver (W6-7).

Usage: check_gold.py [--namespace gold] [--sources silver]

Emits one BDSP_RESULT record per check: {check, expected, actual, passed}, then a summary record.
Assumes the gold tables were built over the whole silver period.
"""
from __future__ import annotations

import argparse
from functools import reduce

from pyspark.sql import Window, functions as F

from bdsp.common import emit, spark_session


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--namespace", default="gold")
    ap.add_argument("--sources", default="silver")
    a = ap.parse_args()
    s = spark_session("check-gold")
    g = lambda n: s.table(f"lake.{a.namespace}.{n}")  # noqa: E731

    def sv(n):
        frames = [s.table(f"lake.{source}.{n}") for source in a.sources.split(",")]
        return reduce(lambda x, y: x.unionByName(y), frames)

    results: list[bool] = []

    def check(name: str, expected, actual, passed: bool | None = None) -> None:
        ok = (expected == actual) if passed is None else passed
        results.append(ok)
        emit({"job": "check-gold", "check": name, "expected": expected, "actual": actual, "passed": ok})

    def one(df, *aggs):
        return df.agg(*aggs).first()

    ev = sv("events")
    base = ev.agg(F.count("*").alias("events"), F.countDistinct("repo_id").alias("repos"),
                  F.countDistinct("event_date").alias("days"), F.countDistinct("src_hour").alias("hours"),
                  F.sum((F.col("event_type") == "WatchEvent").cast("int")).alias("stars"),
                  F.sum((F.col("event_type") == "ForkEvent").cast("int")).alias("forks"),
                  F.sum((F.col("event_type") == "PushEvent").cast("int")).alias("pushes"),
                  F.sum(((F.col("event_type") == "PullRequestEvent") & (F.col("action") == "opened")).cast("int"))
                  .alias("prs_opened"),
                  F.sum(((F.col("event_type") == "IssuesEvent") & (F.col("action") == "opened")).cast("int"))
                  .alias("issues_opened")).first().asDict()
    commits = one(sv("push_events"), F.sum("distinct_size"))[0]
    pr = sv("pull_request_events")
    merged = pr.where("action = 'closed' AND merged").count()

    for table in ["daily_type_activity", "daily_activity", "repo_daily_activity", "contributor_weekly",
                  "repo_weekly_growth", "repo_segment_mix", "week_coverage"]:
        check(f"{table}.sum(events)", base["events"], one(g(table), F.sum("events"))[0])
    r = one(g("repo_daily_activity"), *[F.sum(c).alias(c) for c in
                                        ["stars", "forks", "pushes", "prs_opened", "issues_opened", "commits",
                                         "prs_merged"]]).asDict()
    for c in ["stars", "forks", "pushes", "prs_opened", "issues_opened"]:
        check(f"repo_daily_activity.sum({c})", base[c], r[c])
    check("repo_daily_activity.sum(commits)", commits, r["commits"])
    check("repo_daily_activity.sum(prs_merged)", merged, r["prs_merged"])
    keys = g("repo_daily_activity").groupBy("activity_date", "repo_id").count().where("count > 1").count()
    check("repo_daily_activity duplicate keys", 0, keys)
    check("daily_activity.rows = days", base["days"], g("daily_activity").count())
    check("week_coverage.sum(sampled_hours)", base["hours"], one(g("week_coverage"), F.sum("sampled_hours"))[0])
    check("repo_segment_mix.sum(repos)", base["repos"], one(g("repo_segment_mix"), F.sum("repos"))[0])

    # Independent brute-force Gini for one full week (global sort) against the histogram method.
    week = g("week_coverage").where("week_idx = 1").first()["week_start"]
    x = (g("contributor_weekly").where((F.col("week_start") == F.lit(week)) & ~F.col("is_bot"))
         .select(F.col("events").cast("double").alias("v")))
    ranked = x.withColumn("i", F.row_number().over(Window.orderBy("v")))
    b = ranked.agg(F.count("*").alias("n"), F.sum("v").alias("s"), F.sum(F.col("i") * F.col("v")).alias("ix")).first()
    brute = 2 * b["ix"] / (b["n"] * b["s"]) - (b["n"] + 1) / b["n"]
    c = g("concentration").where((F.col("grain") == "week") & (F.col("entity") == "actor") &
                                 (F.col("population") == "human") & (F.col("period_start") == F.lit(week))).first()
    check(f"gini actor/human week {week} (brute force)", round(brute, 9), round(c["gini"], 9))
    k = int(-(-b["n"] // 100))
    top = ranked.where(F.col("i") > b["n"] - k).agg(F.sum("v")).first()[0] / b["s"]
    check(f"top1pct share week {week} (brute force)", round(top, 9), round(c["top1pct_share"], 9))
    bad = g("concentration").where("gini < 0 OR gini > 1 OR top1pct_share > top10pct_share OR top10pct_share > 1.000001")
    check("concentration values in range", 0, bad.count())

    life = g("pr_lifecycle")
    n_keys = pr.select("repo_id", "pr_number").distinct().count()
    check("pr_lifecycle.rows = distinct PRs", n_keys, life.count())
    neg = life.where("hours_to_merge < 0 OR hours_to_close < 0").count()
    check("pr_lifecycle negative durations", 0, neg)
    check("pr_lifecycle merged without merged_at", 0, life.where("merged AND merged_at IS NULL").count())

    links = g("issue_pr_links")
    check("issue_pr_links duplicate keys", 0,
          links.groupBy("repo_id", "issue_number", "pr_number").count().where("count > 1").count())

    cdi = g("repo_community_monthly")
    check("community components in [0,1]", 0, cdi.where(
        "breadth < 0 OR breadth > 1 OR balance < 0 OR balance > 1 OR interaction < 0 OR interaction > 1 "
        "OR retention < 0 OR retention > 1 OR cdi < 0 OR cdi > 1").count())

    traj = (g("repo_weekly_growth").where("is_full_week").groupBy("repo_id").agg(F.sum("stars").alias("s"))
            .where("s >= 100").count())
    check("repo_trajectory.rows = repositories with >= 100 stars in full weeks", traj, g("repo_trajectory").count())

    err = one(g("period_contributors"), F.max(F.abs("hll_rel_error")), F.count("*"))
    check("HLL max |relative error| < 3 %", "< 0.03", round(err[0], 5), err[0] < 0.03)

    emit({"job": "check-gold", "summary": True, "checks": len(results), "passed": sum(results),
          "failed": len(results) - sum(results)})
    s.stop()
    if not all(results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
