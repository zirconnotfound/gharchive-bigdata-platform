"""Data-quality checks on the silver layer (W5).

Usage: check_silver.py [--start 2025-06-01 --end 2025-09-30]

Emits one BDSP_RESULT record with:
  - row count per silver table and its reconciliation against silver.events by event type
  - null rate of key / required columns per table
  - duplicate event_id count per table
  - selected value checks (timestamps inside the window, PR merged consistency, closing references)
Exits with status 1 when a reconciliation or uniqueness check fails.
"""
from __future__ import annotations

import argparse
from datetime import date, timedelta

from pyspark.sql import functions as F

from bdsp.common import emit, spark_session

FAMILY_TYPES = {
    "push_events": ["PushEvent"],
    "pull_request_events": ["PullRequestEvent"],
    "issues_events": ["IssuesEvent"],
    "issue_comment_events": ["IssueCommentEvent"],
    "pr_review_events": ["PullRequestReviewEvent", "PullRequestReviewCommentEvent"],
    "fork_events": ["ForkEvent"],
    "ref_events": ["CreateEvent", "DeleteEvent"],
    "release_events": ["ReleaseEvent"],
    "misc_events": ["MemberEvent", "GollumEvent", "CommitCommentEvent", "PublicEvent"],
}
REQUIRED = {
    "events": ["event_id", "event_type", "created_at", "actor_id", "repo_id", "repo_name", "src_hour"],
    "push_events": ["push_id", "ref", "head_sha"],
    "pull_request_events": ["action", "pr_number", "pr_id", "author_id", "pr_created_at"],
    "issues_events": ["action", "issue_number", "issue_id", "author_id"],
    "issue_comment_events": ["issue_number", "comment_id", "comment_author_id"],
    "pr_review_events": ["pr_number", "review_id", "reviewer_id"],
    "fork_events": ["forkee_repo_id"],
    "ref_events": ["ref_type"],
    "release_events": ["release_id", "tag_name"],
    "misc_events": [],
}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2025-06-01")
    ap.add_argument("--end", default="2025-09-30")
    a = ap.parse_args()
    spark = spark_session("check-silver")
    window = (F.col("created_at") >= F.lit(a.start).cast("timestamp")) & \
             (F.col("created_at") < F.date_add(F.lit(a.end).cast("date"), 1).cast("timestamp"))

    ev = spark.table("lake.silver.events").where(window)
    by_type = {r["event_type"]: r["count"] for r in ev.groupBy("event_type").count().collect()}
    out: dict = {"job": "check-silver", "window": f"{a.start}..{a.end}", "events_by_type": by_type, "tables": {}}

    for name, required in REQUIRED.items():
        df = spark.table(f"lake.silver.{name}").where(window)
        aggs = [F.count("*").alias("rows"), F.countDistinct("event_id").alias("distinct_ids")]
        aggs += [F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}") for c in required]
        r = df.agg(*aggs).first().asDict()
        rows = r.pop("rows")
        t = {"rows": rows, "duplicate_ids": rows - r.pop("distinct_ids"),
             "null_rate": {k[5:]: round((v or 0) / rows, 6) if rows else None for k, v in r.items()}}
        if name in FAMILY_TYPES:
            expected = sum(by_type.get(x, 0) for x in FAMILY_TYPES[name])
            t["expected_from_events"] = expected
            t["reconciled"] = expected == rows
        out["tables"][name] = t

    pr = spark.table("lake.silver.pull_request_events").where(window)
    out["checks"] = {
        "events_outside_src_hour": ev.where(F.date_trunc("hour", "created_at") != F.col("src_hour")).count(),
        "bot_share": ev.agg(F.avg(F.col("is_bot").cast("double"))).first()[0],
        "pr_closed_merged_without_merged_at": pr.where("action = 'closed' AND merged AND pr_merged_at IS NULL").count(),
        "pr_merged_at_without_merged": pr.where("pr_merged_at IS NOT NULL AND NOT merged").count(),
        "pr_with_closing_refs": pr.where(F.size("closing_refs") > 0).count(),
        "pr_rows": pr.count(),
        "cross_repo_pr_share": pr.agg(F.avg(F.col("is_cross_repo").cast("double"))).first()[0],
    }
    out["batches"] = latest_batches(spark, a.start, a.end)

    failures = [f"{n}: row count differs from silver.events" for n, t in out["tables"].items()
                if t.get("reconciled") is False]
    failures += [f"{n}: duplicate event_id" for n, t in out["tables"].items() if t["duplicate_ids"]]
    events = out["tables"]["events"]["rows"]
    if events == 0:
        failures.append("no events in the window")
    if out["batches"]["covers_window"] and out["batches"]["curated"] != events:
        failures.append("events differ from the rows reported by the curation batches")
    out["failures"], out["ok"] = failures, not failures
    emit(out)
    spark.stop()
    if failures:
        raise SystemExit(1)


def latest_batches(spark, start: str, end: str) -> dict:
    """Totals of the data-quality records that describe the current table content inside the window.

    Re-running a date range appends new records, so older records overlapping a newer one are ignored.
    """
    rows = (spark.table("lake.ops.dq_batches")
            .where((F.col("batch_start") >= F.lit(start)) & (F.col("batch_end") <= F.lit(end)))
            .orderBy(F.desc("run_ts")).collect())
    picked, days = [], set()
    for r in rows:
        span = {r["batch_start"] + timedelta(d) for d in range((r["batch_end"] - r["batch_start"]).days + 1)}
        if not span & days:
            picked.append(r)
            days |= span
    keys = {"files": "files", "raw_rows": "raw_rows", "corrupt": "corrupt_rows", "duplicates": "duplicate_rows",
            "null_keys": "null_key_rows", "curated": "curated_rows"}
    window_days = (date.fromisoformat(end) - date.fromisoformat(start)).days + 1
    return {"batches": len(picked), "covers_window": len(days) == window_days,
            **{k: sum(r[c] for r in picked) for k, c in keys.items()}}


if __name__ == "__main__":
    main()
