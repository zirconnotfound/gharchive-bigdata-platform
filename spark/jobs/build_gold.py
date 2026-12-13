"""Silver -> gold analytics tables (W6-7).

Usage: build_gold.py [--tables all|t1,t2] [--start 2025-06-01 --end 2025-09-30] [--namespace gold] [--sources silver]

--sources lists the namespaces that hold silver tables; their rows are combined (they must cover distinct days).

Incremental unit:
  * daily tables (daily_type_activity, daily_activity, repo_daily_activity) are partitioned by month; the
    requested range is widened to whole months and only those partitions are overwritten;
  * every other table is derived over the whole period and replaced atomically.
Each built table appends one record (rows, seconds) to lake.ops.gold_runs.
"""
from __future__ import annotations

import argparse
import calendar
import time
from datetime import date

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from bdsp.common import emit, spark_session

PERIOD_START, PERIOD_END = "2025-06-01", "2025-09-30"
# An actor is a "contributor" when it performed at least one of these (stars and forks express interest only).
CONTRIBUTION = ["PushEvent", "PullRequestEvent", "IssuesEvent", "IssueCommentEvent", "PullRequestReviewEvent",
                "PullRequestReviewCommentEvent", "CommitCommentEvent", "GollumEvent", "ReleaseEvent"]
INTERACTION = ["IssueCommentEvent", "PullRequestReviewEvent", "PullRequestReviewCommentEvent", "CommitCommentEvent"]
# Growth detection
BASELINE_WEEKS = 4
Z_MIN, STARS_MIN, CONTRIB_MIN = 4.0, 20, 10
# Star-trajectory classes
TRAJECTORY_MIN_STARS, BURST_PEAK_SHARE, TREND_RATIO = 100, 0.5, 1.5
# Community-development index
CDI_MIN_CONTRIBUTORS, CDI_BREADTH_CAP = 5, 100


def week_of(c):
    return F.to_date(F.date_trunc("week", c))


def month_of(c):
    return F.to_date(F.date_trunc("month", c))


def cnt(cond):
    return F.sum(F.when(cond, 1).otherwise(0)).cast("long")


class Builder:
    def __init__(self, spark: SparkSession, ns: str, start: str, end: str, sources: list[str]):
        self.s, self.ns, self.sources = spark, f"lake.{ns}", sources
        s, e = date.fromisoformat(start), date.fromisoformat(end)
        self.m_start = s.replace(day=1)
        self.m_end = e.replace(day=calendar.monthrange(e.year, e.month)[1])
        self.start, self.end = start, end

    # ------------------------------------------------------------------ helpers
    def silver(self, name: str, months_only: bool = False) -> DataFrame:
        df = self.s.table(f"lake.{self.sources[0]}.{name}")
        for source in self.sources[1:]:
            df = df.unionByName(self.s.table(f"lake.{source}.{name}"))
        lo, hi = (self.m_start, self.m_end) if months_only else (self.start, self.end)
        return df.where((F.col("created_at") >= F.lit(str(lo)).cast("timestamp")) &
                        (F.col("created_at") < F.date_add(F.lit(str(hi)).cast("date"), 1).cast("timestamp")))

    def gold(self, name: str) -> DataFrame:
        return self.s.table(f"{self.ns}.{name}")

    def replace(self, df: DataFrame, name: str, sort: list[str] | None = None) -> None:
        if sort:
            df = df.sortWithinPartitions(*sort)
        (df.writeTo(f"{self.ns}.{name}").tableProperty("write.parquet.compression-codec", "zstd")
         .createOrReplace())

    def by_month(self, df: DataFrame, name: str, date_col: str, sort: list[str]) -> None:
        full = f"{self.ns}.{name}"
        # Rows arrive already distributed; sorting by date first also clusters them by month partition.
        df = df.sortWithinPartitions(date_col, *sort)
        if self.s.catalog.tableExists(full):
            df.writeTo(full).overwritePartitions()
        else:
            (df.writeTo(full).tableProperty("write.parquet.compression-codec", "zstd")
             .tableProperty("write.distribution-mode", "none").partitionedBy(F.months(date_col)).create())

    def contributions(self) -> DataFrame:
        return self.silver("events").where(F.col("event_type").isin(CONTRIBUTION) & ~F.col("is_bot"))

    def bots(self) -> DataFrame:
        return self.gold("contributor_weekly").where("is_bot").select("actor_id").distinct()

    # ------------------------------------------------------------------ daily
    def daily_type_activity(self):
        df = (self.silver("events", months_only=True)
              .groupBy(F.col("event_date").alias("activity_date"), "event_hour", "event_type", "is_bot")
              .agg(F.count("*").alias("events"), F.countDistinct("actor_id").alias("actors"),
                   F.countDistinct("repo_id").alias("repos")))
        self.by_month(df.coalesce(1), "daily_type_activity", "activity_date",
                      ["event_hour", "event_type"])

    def daily_activity(self):
        ev = self.silver("events", months_only=True).withColumnRenamed("event_date", "activity_date")
        base = ev.groupBy("activity_date").agg(
            F.count("*").alias("events"), cnt(~F.col("is_bot")).alias("human_events"),
            F.countDistinct("src_hour").alias("sampled_hours"))
        actors = (ev.groupBy("activity_date", "actor_id")
                  .agg(F.first("is_bot").alias("is_bot"),
                       F.max(F.col("event_type").isin(CONTRIBUTION)).alias("contrib"))
                  .groupBy("activity_date")
                  .agg(F.count("*").alias("actors"), cnt(~F.col("is_bot")).alias("human_actors"),
                       cnt(~F.col("is_bot") & F.col("contrib")).alias("contributors"),
                       F.hll_sketch_agg(F.when(~F.col("is_bot") & F.col("contrib"), F.col("actor_id")), 14)
                       .alias("contributor_sketch")))
        repos = (ev.groupBy("activity_date", "repo_id")
                 .agg(F.max(~F.col("is_bot")).alias("human"))
                 .groupBy("activity_date")
                 .agg(F.count("*").alias("active_repos"), cnt(F.col("human")).alias("human_active_repos")))
        df = base.join(actors, "activity_date").join(repos, "activity_date")
        self.by_month(df.coalesce(1), "daily_activity", "activity_date", [])

    def repo_daily_activity(self):
        ev = self.silver("events", months_only=True).withColumnRenamed("event_date", "activity_date")
        t, a = F.col("event_type"), F.col("action")
        measures = {
            "pushes": t == "PushEvent",
            "prs_opened": (t == "PullRequestEvent") & (a == "opened"),
            "prs_closed": (t == "PullRequestEvent") & (a == "closed"),
            "issues_opened": (t == "IssuesEvent") & (a == "opened"),
            "issues_closed": (t == "IssuesEvent") & (a == "closed"),
            "issue_comments": t == "IssueCommentEvent",
            "reviews": t.isin("PullRequestReviewEvent", "PullRequestReviewCommentEvent"),
            "stars": t == "WatchEvent",
            "forks": t == "ForkEvent",
            "releases": t == "ReleaseEvent",
        }
        per_actor = ev.groupBy("activity_date", "repo_id", "actor_id").agg(
            F.max_by("repo_name", "created_at").alias("repo_name"), F.max("created_at").alias("last_at"),
            F.max("org_id").alias("org_id"), F.first("is_bot").alias("is_bot"), F.count("*").alias("events"),
            cnt(t.isin(CONTRIBUTION)).alias("contrib"), *[cnt(c).alias(k) for k, c in measures.items()])
        repo = per_actor.groupBy("activity_date", "repo_id").agg(
            F.max_by("repo_name", "last_at").alias("repo_name"), F.max("org_id").alias("org_id"),
            F.sum("events").alias("events"),
            F.sum(F.when(~F.col("is_bot"), F.col("events")).otherwise(0)).alias("human_events"),
            F.count("*").alias("actors"), cnt(~F.col("is_bot")).alias("human_actors"),
            cnt(~F.col("is_bot") & (F.col("contrib") > 0)).alias("human_contributors"),
            *[F.sum(k).alias(k) for k in measures])
        day_repo = [F.to_date("created_at").alias("activity_date"), "repo_id"]
        commits = (self.silver("push_events", months_only=True).groupBy(*day_repo)
                   .agg(F.sum("distinct_size").alias("commits")))
        merged = (self.silver("pull_request_events", months_only=True).where("action = 'closed' AND merged")
                  .groupBy(*day_repo).agg(F.count("*").alias("prs_merged")))
        df = (repo.join(commits, ["activity_date", "repo_id"], "left")
              .join(merged, ["activity_date", "repo_id"], "left")
              .fillna(0, ["commits", "prs_merged"]))
        self.by_month(df.repartitionByRange(24, "activity_date", "repo_id"), "repo_daily_activity",
                      "activity_date", ["repo_id"])

    # ------------------------------------------------------------------ weekly
    def week_coverage(self):
        hours = self.silver("events").groupBy("src_hour").count()
        median = hours.agg(F.percentile_approx("count", 0.5)).first()[0]
        wk = hours.groupBy(week_of("src_hour").alias("week_start")).agg(
            F.countDistinct(F.to_date("src_hour")).alias("days"), F.count("*").alias("sampled_hours"),
            cnt(F.col("count") < median * 0.6).alias("low_coverage_hours"), F.sum("count").alias("events"))
        first = wk.agg(F.min("week_start")).first()[0]
        df = (wk.withColumn("week_idx", (F.datediff("week_start", F.lit(first)) / 7).cast("int"))
              .withColumn("is_full_week", F.col("days") == 7))
        self.replace(df.coalesce(1), "week_coverage")

    def contributor_weekly(self):
        t = F.col("event_type")
        fam = {"pushes": t == "PushEvent", "pr_events": t == "PullRequestEvent", "issue_events": t == "IssuesEvent",
               "comments": t.isin("IssueCommentEvent", "CommitCommentEvent"),
               "reviews": t.isin("PullRequestReviewEvent", "PullRequestReviewCommentEvent"),
               "forks": t == "ForkEvent", "stars": t == "WatchEvent"}
        per_repo = self.silver("events").groupBy(week_of("created_at").alias("week_start"), "actor_id", "repo_id").agg(
            F.max_by("actor_login", "created_at").alias("actor_login"), F.max("created_at").alias("last_at"),
            F.first("is_bot").alias("is_bot"), F.count("*").alias("events"),
            cnt(t.isin(CONTRIBUTION)).alias("contribution_events"), *[cnt(c).alias(k) for k, c in fam.items()])
        df = per_repo.groupBy("week_start", "actor_id").agg(
            F.max_by("actor_login", "last_at").alias("actor_login"), F.max("is_bot").alias("is_bot"),
            F.count("*").alias("repos_touched"),
            *[F.sum(k).alias(k) for k in ["events", "contribution_events", *fam]])
        self.replace(df.repartition(24, "week_start"), "contributor_weekly", ["week_start", "actor_id"])

    def period_contributors(self):
        days = self.contributions().select(F.col("event_date").alias("d"), "actor_id").distinct()
        days = days.persist(StorageLevel.DISK_ONLY)
        sk = self.gold("daily_activity").select(F.col("activity_date").alias("d"), "contributor_sketch")
        out = None
        for grain, expr in [("day", F.col("d")), ("week", week_of("d")), ("month", month_of("d")),
                            ("period", F.lit(date.fromisoformat(self.start)))]:
            exact = (days.select(expr.alias("period_start"), "actor_id").distinct()
                     .groupBy("period_start").agg(F.count("*").alias("contributors_exact")))
            approx = (sk.groupBy(expr.alias("period_start"))
                      .agg(F.hll_sketch_estimate(F.hll_union_agg("contributor_sketch")).alias("contributors_hll")))
            part = exact.join(approx, "period_start").withColumn("grain", F.lit(grain))
            out = part if out is None else out.unionByName(part)
        out = out.withColumn("hll_rel_error",
                             (F.col("contributors_hll") - F.col("contributors_exact")) / F.col("contributors_exact"))
        self.replace(out.coalesce(1), "period_contributors")
        days.unpersist()

    def repo_weekly_growth(self):
        rd = self.gold("repo_daily_activity").where(F.col("activity_date").between(self.start, self.end))
        sums = ["events", "human_events", "pushes", "commits", "prs_opened", "prs_merged", "issues_opened",
                "issues_closed", "issue_comments", "reviews", "stars", "forks", "releases"]
        wk = rd.groupBy(week_of("activity_date").alias("week_start"), "repo_id").agg(
            F.max_by("repo_name", "activity_date").alias("repo_name"), F.count("*").alias("active_days"),
            *[F.sum(c).alias(c) for c in sums])
        people = (self.contributions().select(week_of("created_at").alias("week_start"), "repo_id", "actor_id")
                  .distinct().groupBy("week_start", "repo_id").agg(F.count("*").alias("human_contributors")))
        cov = self.gold("week_coverage").select("week_start", "week_idx", "is_full_week")
        df = (wk.join(people, ["week_start", "repo_id"], "left").fillna(0, ["human_contributors"])
              .join(F.broadcast(cov), "week_start"))
        full = [r["week_idx"] for r in cov.where("is_full_week").collect()]
        first_eligible = min(full, default=10**6) + BASELINE_WEEKS  # no full week -> no baseline
        eligible = (F.col("week_idx") >= first_eligible) & F.col("is_full_week")
        base = Window.partitionBy("repo_id").orderBy("week_idx").rangeBetween(-BASELINE_WEEKS, -1)
        hist = Window.partitionBy("repo_id").orderBy("week_idx").rangeBetween(Window.unboundedPreceding, 0)
        df = (df.withColumn("cum_stars", F.sum("stars").over(hist))
              .withColumn("cum_forks", F.sum("forks").over(hist))
              .withColumn("prev_events", F.sum("events").over(
                  Window.partitionBy("repo_id").orderBy("week_idx").rangeBetween(-1, -1)))
              .withColumn("wow_events_change", F.col("events") - F.coalesce("prev_events", F.lit(0))))
        # Weeks without a row count as zero: mean and variance are taken over BASELINE_WEEKS, not over rows.
        for m in ["stars", "human_contributors", "human_events"]:
            mean = F.coalesce(F.sum(m).over(base), F.lit(0)) / BASELINE_WEEKS
            sq = F.coalesce(F.sum(F.col(m).cast("double") * F.col(m)).over(base), F.lit(0.0)) / BASELINE_WEEKS
            std = F.sqrt(F.greatest(sq - mean * mean, F.lit(0.0)))
            floor = F.greatest(std, F.sqrt(mean), F.lit(1.0))
            df = (df.withColumn(f"{m}_baseline", F.when(eligible, mean))
                  .withColumn(f"{m}_z", F.when(eligible, (F.col(m) - mean) / floor)))
        df = df.drop("prev_events")
        self.replace(df.repartition(48, "week_start", "repo_id"), "repo_weekly_growth", ["week_start", "repo_id"])

    def repo_trajectory(self):
        """Star trajectory over the full weeks, for repositories with enough stars to have a shape."""
        g = self.gold("repo_weekly_growth").where("is_full_week")
        lo, hi = g.agg(F.min("week_idx"), F.max("week_idx")).first()
        half = (hi - lo + 1) // 2  # equal halves; with an odd number of weeks the middle one is in neither
        t = g.groupBy("repo_id").agg(
            F.max_by("repo_name", "week_idx").alias("repo_name"), F.sum("stars").alias("stars"),
            F.max("stars").alias("peak_week_stars"), F.max_by("week_idx", "stars").alias("peak_week_idx"),
            F.sum(F.when(F.col("week_idx") < lo + half, F.col("stars")).otherwise(0)).alias("first_half_stars"),
            F.sum(F.when(F.col("week_idx") > hi - half, F.col("stars")).otherwise(0)).alias("second_half_stars"),
            cnt(F.col("stars") > 0).alias("weeks_with_stars"), F.sum("forks").alias("forks"),
            F.sum("human_events").alias("human_events"))
        first, second = F.col("first_half_stars"), F.col("second_half_stars")
        df = (t.where(F.col("stars") >= TRAJECTORY_MIN_STARS)
              .withColumn("peak_share", F.col("peak_week_stars") / F.col("stars"))
              .withColumn("pattern", F.when(F.col("peak_share") >= BURST_PEAK_SHARE, "burst")
                          .when(second >= first * TREND_RATIO, "rising")
                          .when(first >= second * TREND_RATIO, "declining").otherwise("steady")))
        self.replace(df.coalesce(1), "repo_trajectory", ["pattern", "repo_id"])

    def growth_anomalies(self):
        g = self.gold("repo_weekly_growth")
        star = (F.col("stars") >= STARS_MIN) & (F.col("stars_z") >= Z_MIN)
        people = (F.col("human_contributors") >= CONTRIB_MIN) & (F.col("human_contributors_z") >= Z_MIN)
        df = (g.where(star | people)
              .withColumn("signal", F.when(star & people, "stars+contributors").when(star, "stars")
                          .otherwise("contributors"))
              .withColumn("score", F.greatest(F.when(star, F.col("stars_z")), F.when(people, F.col("human_contributors_z"))))
              .withColumn("no_prior_activity", F.col("human_events_baseline") == 0)
              .withColumn("rank_in_week", F.row_number().over(
                  Window.partitionBy("week_start").orderBy(F.desc("score"), "repo_id")))
              .select("week_start", "week_idx", "rank_in_week", "repo_id", "repo_name", "signal", "score",
                      "no_prior_activity", "stars", "stars_baseline", "stars_z", "human_contributors",
                      "human_contributors_baseline", "human_contributors_z", "human_events", "forks"))
        self.replace(df.coalesce(1), "growth_anomalies", ["week_start", "rank_in_week"])

    def repo_segment_mix(self):
        sums = ["events", "human_events", "pushes", "prs_opened", "prs_merged", "issues_opened", "issue_comments",
                "reviews", "stars", "forks", "releases"]
        repo = (self.gold("repo_daily_activity").where(F.col("activity_date").between(self.start, self.end))
                .groupBy("repo_id").agg(F.max("org_id").alias("org_id"), *[F.sum(c).alias(c) for c in sums]))
        e = F.col("events")
        tier = (F.when(e == 1, "1: 1 event").when(e <= 10, "2: 2-10").when(e <= 100, "3: 11-100")
                .when(e <= 1000, "4: 101-1000").otherwise("5: >1000"))
        df = (repo.withColumn("size_tier", tier)
              .withColumn("owner_type", F.when(F.col("org_id").isNotNull(), "organisation").otherwise("user"))
              .withColumn("automation", F.when(F.col("human_events") * 2 < e, "bot-dominated")
                          .otherwise("human-dominated"))
              .groupBy("size_tier", "owner_type", "automation")
              .agg(F.count("*").alias("repos"), *[F.sum(c).alias(c) for c in sums]))
        self.replace(df.coalesce(1), "repo_segment_mix")

    def concentration(self):
        repo = self.gold("repo_weekly_growth").select("week_start", F.col("repo_id").alias("id"), "events",
                                                      "human_events")
        actor = self.gold("contributor_weekly").select("week_start", F.col("actor_id").alias("id"), "events",
                                                       "is_bot")
        frames = [
            ("repository", "all", repo.select("week_start", "id", F.col("events").alias("v"))),
            ("repository", "human", repo.select("week_start", "id", F.col("human_events").alias("v"))),
            ("actor", "all", actor.select("week_start", "id", F.col("events").alias("v"))),
            ("actor", "human", actor.where(~F.col("is_bot")).select("week_start", "id", F.col("events").alias("v"))),
        ]
        hist = None
        for entity, population, df in frames:
            df = df.where("v > 0")
            weekly = df.select(F.lit("week").alias("grain"), F.col("week_start").alias("period_start"), "v")
            total = df.groupBy("id").agg(F.sum("v").alias("v")).select(
                F.lit("period").alias("grain"), F.lit(date.fromisoformat(self.start)).alias("period_start"), "v")
            h = (weekly.unionByName(total).groupBy("grain", "period_start", "v").agg(F.count("*").alias("n"))
                 .withColumn("entity", F.lit(entity)).withColumn("population", F.lit(population)))
            hist = h if hist is None else hist.unionByName(h)
        # Exact Gini and top-k shares from the frequency distribution (value v held by n entities).
        keys = ["grain", "period_start", "entity", "population"]
        hist = hist.persist(StorageLevel.MEMORY_AND_DISK)
        tot = hist.groupBy(*keys).agg(F.sum("n").alias("n_all"), F.sum(F.col("n") * F.col("v")).alias("v_all"))
        asc = Window.partitionBy(*keys).orderBy("v").rowsBetween(Window.unboundedPreceding, -1)
        desc = Window.partitionBy(*keys).orderBy(F.desc("v")).rowsBetween(Window.unboundedPreceding, -1)
        x = (hist.withColumn("below", F.coalesce(F.sum("n").over(asc), F.lit(0)))
             .withColumn("above", F.coalesce(F.sum("n").over(desc), F.lit(0))).join(F.broadcast(tot), keys))
        n, v = F.col("n").cast("double"), F.col("v").cast("double")
        rank_sum = v * (n * F.col("below") + n * (n + 1) / 2)

        def top(k):
            return F.sum(F.greatest(F.lit(0), F.least(F.col("n"), k - F.col("above"))) * F.col("v"))

        df = (x.groupBy(*keys, "n_all", "v_all").agg(
            F.sum(rank_sum).alias("rank_sum"), top(F.ceil(F.col("n_all") * 0.01)).alias("top1pct"),
            top(F.ceil(F.col("n_all") * 0.10)).alias("top10pct"), top(F.lit(10)).alias("top10"), F.max("v").alias("max_events"))
            .select(*keys, F.col("n_all").alias("entities"), F.col("v_all").alias("events"),
                    (2 * F.col("rank_sum") / (F.col("n_all").cast("double") * F.col("v_all"))
                     - (F.col("n_all") + 1) / F.col("n_all")).alias("gini"),
                    (F.col("top1pct") / F.col("v_all")).alias("top1pct_share"),
                    (F.col("top10pct") / F.col("v_all")).alias("top10pct_share"),
                    (F.col("top10") / F.col("v_all")).alias("top10_share"), "max_events"))
        self.replace(df.coalesce(1), "concentration", ["grain", "entity", "population", "period_start"])
        hist.unpersist()

    # ------------------------------------------------------------------ issues and pull requests
    def issue_pr_links(self):
        pr = self.silver("pull_request_events")
        body = pr.select("repo_id", F.explode("closing_refs").alias("issue_number"), "pr_number",
                         F.lit("pr_body").alias("source"), "created_at")
        comment = (self.silver("issue_comment_events").where("is_pull_request")
                   .select("repo_id", F.explode("closing_refs").alias("issue_number"),
                           F.col("issue_number").alias("pr_number"), F.lit("pr_comment").alias("source"), "created_at"))
        links = (body.unionByName(comment).where("issue_number > 0 AND issue_number <> pr_number")
                 .groupBy("repo_id", "issue_number", "pr_number")
                 .agg(F.array_sort(F.collect_set("source")).alias("sources"), F.min("created_at").alias("first_linked_at")))
        snap = (self.silver("issues_events")
                .select("repo_id", "issue_number", "created_at", "issue_state", "issue_created_at", "issue_closed_at")
                .unionByName(self.silver("issue_comment_events").where("NOT is_pull_request")
                             .select("repo_id", "issue_number", "created_at", "issue_state",
                                     F.lit(None).cast("timestamp").alias("issue_created_at"),
                                     F.lit(None).cast("timestamp").alias("issue_closed_at")))
                .groupBy("repo_id", "issue_number")
                .agg(F.max_by("issue_state", "created_at").alias("issue_state"),
                     F.max("issue_created_at").alias("issue_created_at"),
                     F.max("issue_closed_at").alias("issue_closed_at"), F.lit(True).alias("is_issue")))
        prs = pr.groupBy("repo_id", "pr_number").agg(F.max("merged").alias("pr_merged"),
                                                     F.max("pr_merged_at").alias("pr_merged_at"))
        targets = prs.select("repo_id", F.col("pr_number").alias("issue_number"), F.lit(True).alias("is_pr"))
        df = (links.join(snap, ["repo_id", "issue_number"], "left")
              .join(targets, ["repo_id", "issue_number"], "left")
              .join(prs, ["repo_id", "pr_number"], "left")
              .withColumn("target_kind", F.when(F.col("is_issue"), "issue").when(F.col("is_pr"), "pull_request")
                          .otherwise("unobserved"))
              .drop("is_issue", "is_pr"))
        self.replace(df.repartition(4, "repo_id"), "issue_pr_links", ["repo_id", "issue_number"])

    def pr_lifecycle(self):
        pr = self.silver("pull_request_events")
        closed = F.col("action") == "closed"
        life = pr.groupBy("repo_id", "pr_number").agg(
            F.max("author_id").alias("author_id"),
            F.max_by("author_association", "created_at").alias("author_association"),
            F.min("pr_created_at").alias("pr_created_at"), F.min("created_at").alias("first_seen_at"),
            F.max(F.col("action") == "opened").alias("opened_observed"), F.max(closed).alias("closed_observed"),
            F.max_by("pr_state", "created_at").alias("last_state"),
            F.max(F.when(closed, F.col("pr_closed_at"))).alias("closed_at"),
            F.coalesce(F.max("merged"), F.lit(False)).alias("merged"), F.max("pr_merged_at").alias("merged_at"),
            F.max("is_cross_repo").alias("is_cross_repo"), F.max_by("additions", "created_at").alias("additions"),
            F.max_by("deletions", "created_at").alias("deletions"),
            F.max_by("changed_files", "created_at").alias("changed_files"))
        rv = (self.silver("pr_review_events").groupBy("repo_id", "pr_number", "reviewer_id")
              .agg(F.count("*").alias("n")))
        reviews = (rv.join(life.select("repo_id", "pr_number", "author_id"), ["repo_id", "pr_number"])
                   .groupBy("repo_id", "pr_number")
                   .agg(F.sum("n").alias("review_events"),
                        cnt(F.col("reviewer_id") != F.col("author_id")).alias("independent_reviewers")))
        linked = (self.gold("issue_pr_links").where("target_kind <> 'pull_request'")
                  .groupBy("repo_id", "pr_number").agg(F.count("*").alias("linked_issues")))
        hours = lambda a: (F.unix_timestamp(a) - F.unix_timestamp("pr_created_at")) / 3600.0  # noqa: E731
        df = (life.join(reviews, ["repo_id", "pr_number"], "left").join(linked, ["repo_id", "pr_number"], "left")
              .fillna(0, ["review_events", "independent_reviewers", "linked_issues"])
              .join(F.broadcast(self.bots().withColumnRenamed("actor_id", "author_id")
                                .withColumn("bot", F.lit(True))), "author_id", "left")
              .withColumn("author_is_bot", F.coalesce("bot", F.lit(False))).drop("bot")
              .withColumn("hours_to_close", F.when(F.col("closed_observed"), hours("closed_at")))
              .withColumn("hours_to_merge", F.when(F.col("merged"), hours("merged_at"))))
        self.replace(df.repartition(16, "repo_id"), "pr_lifecycle", ["repo_id", "pr_number"])

    def issue_pr_weekly(self):
        bots = F.broadcast(self.bots().withColumnRenamed("actor_id", "author_id").withColumn("bot", F.lit(True)))
        wk = week_of("created_at").alias("week_start")
        pr = self.silver("pull_request_events").select(
            wk, "author_id", F.lit("pr").alias("kind"), "action", "merged",
            ((F.unix_timestamp("pr_merged_at") - F.unix_timestamp("pr_created_at")) / 3600.0).alias("h"))
        iss = self.silver("issues_events").select(
            wk, "author_id", F.lit("issue").alias("kind"), "action", F.lit(None).cast("boolean").alias("merged"),
            F.lit(None).cast("double").alias("h"))
        x = (pr.unionByName(iss).join(bots, "author_id", "left")
             .withColumn("author_type", F.when(F.col("bot"), "bot").otherwise("human")))
        x = x.unionByName(x.withColumn("author_type", F.lit("all")))
        k, a = F.col("kind"), F.col("action")
        merged = (k == "pr") & (a == "closed") & F.col("merged")
        df = (x.groupBy("week_start", "author_type").agg(
            cnt((k == "issue") & (a == "opened")).alias("issues_opened"),
            cnt((k == "issue") & (a == "closed")).alias("issues_closed"),
            cnt((k == "pr") & (a == "opened")).alias("prs_opened"),
            cnt((k == "pr") & (a == "closed")).alias("prs_closed"), cnt(merged).alias("prs_merged"),
            F.percentile_approx(F.when(merged, F.col("h")), 0.5, 10000).alias("median_hours_to_merge"),
            F.percentile_approx(F.when(merged, F.col("h")), 0.9, 10000).alias("p90_hours_to_merge"))
            .withColumn("merge_rate", F.col("prs_merged") / F.col("prs_closed"))
            .withColumn("issue_to_pr_ratio", F.col("issues_opened") / F.col("prs_opened")))
        self.replace(df.coalesce(1), "issue_pr_weekly", ["author_type", "week_start"])

    # ------------------------------------------------------------------ community metric
    def repo_community_monthly(self):
        ev = self.contributions()
        person = (ev.groupBy(month_of("created_at").alias("month"), "repo_id", "actor_id")
                  .agg(F.count("*").alias("e"), F.max(F.col("event_type").isin(INTERACTION)).alias("interacts"),
                       F.max_by("repo_name", "created_at").alias("repo_name"))
                  .persist(StorageLevel.DISK_ONLY))
        prev = person.select(F.add_months("month", 1).alias("month"), "repo_id", "actor_id",
                             F.lit(True).alias("was_here"))
        prev_size = prev.groupBy("month", "repo_id").agg(F.count("*").alias("prev_contributors"))
        agg = (person.join(prev, ["month", "repo_id", "actor_id"], "left")
               .groupBy("month", "repo_id").agg(
                   F.max("repo_name").alias("repo_name"), F.count("*").alias("contributors"),
                   F.sum("e").alias("contribution_events"), F.max("e").alias("top_e"),
                   F.sum(F.col("e") * F.log(F.col("e").cast("double"))).alias("elne"),
                   F.avg(F.col("interacts").cast("double")).alias("interaction"),
                   cnt(F.col("was_here")).alias("returning")))
        first_month = date.fromisoformat(self.start).replace(day=1)
        h, total = F.col("contributors"), F.col("contribution_events").cast("double")
        df = (agg.join(prev_size, ["month", "repo_id"], "left")
              .where(h >= CDI_MIN_CONTRIBUTORS)
              .withColumn("prev_contributors", F.when(F.col("month") > F.lit(first_month),
                                                      F.coalesce("prev_contributors", F.lit(0))))
              .withColumn("breadth", F.least(F.lit(1.0), F.log(h.cast("double")) / F.log(F.lit(float(CDI_BREADTH_CAP)))))
              .withColumn("balance", F.greatest(F.lit(0.0), F.least(F.lit(1.0),
                          (F.log(total) - F.col("elne") / total) / F.log(h.cast("double")))))
              .withColumn("top_contributor_share", F.col("top_e") / total)
              .withColumn("newcomer_share", F.when(F.col("month") > F.lit(first_month), 1 - F.col("returning") / h))
              .withColumn("retention", F.when(F.col("prev_contributors") >= CDI_MIN_CONTRIBUTORS,
                                              F.col("returning") / F.col("prev_contributors")))
              .withColumn("cdi", (F.col("breadth") + F.col("balance") + F.col("interaction") + F.col("retention")) / 4)
              .drop("top_e", "elne"))
        self.replace(df.repartition(3, "month"), "repo_community_monthly", ["month", "repo_id"])
        person.unpersist()


# Build order matters: later tables read earlier ones.
ORDER = ["daily_type_activity", "daily_activity", "repo_daily_activity", "week_coverage", "contributor_weekly",
         "period_contributors", "repo_weekly_growth", "repo_trajectory", "growth_anomalies", "repo_segment_mix", "concentration",
         "issue_pr_links", "pr_lifecycle", "issue_pr_weekly", "repo_community_monthly"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tables", default="all")
    ap.add_argument("--start", default=PERIOD_START)
    ap.add_argument("--end", default=PERIOD_END)
    ap.add_argument("--namespace", default="gold")
    ap.add_argument("--sources", default="silver")
    a = ap.parse_args()
    wanted = ORDER if a.tables == "all" else [t for t in ORDER if t in a.tables.split(",")]
    spark = spark_session("build-gold")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{a.namespace}")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.ops")
    spark.sql("CREATE TABLE IF NOT EXISTS lake.ops.gold_runs (namespace STRING, table_name STRING, start_date STRING, "
              "end_date STRING, rows BIGINT, seconds DOUBLE, app_id STRING, run_ts TIMESTAMP) USING iceberg")
    b = Builder(spark, a.namespace, a.start, a.end, a.sources.split(","))
    for name in wanted:
        spark.sparkContext.setJobDescription(f"gold.{name}")
        t0 = time.time()
        getattr(b, name)()
        secs = round(time.time() - t0, 1)
        rows = b.gold(name).count()
        spark.createDataFrame(
            [(a.namespace, name, a.start, a.end, rows, secs, spark.sparkContext.applicationId)],
            "namespace string, table_name string, start_date string, end_date string, rows bigint, seconds double, "
            "app_id string").withColumn("run_ts", F.current_timestamp()).writeTo("lake.ops.gold_runs").append()
        emit({"job": "build-gold", "table": name, "rows": rows, "seconds": secs})
    spark.stop()


if __name__ == "__main__":
    main()
