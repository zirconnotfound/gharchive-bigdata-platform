"""Raw GH Archive archives -> Iceberg silver tables (W5).

Usage (driver args): curate_silver.py --start 2025-06-01 --end 2025-09-30 [--batch-days 4] [--namespace silver]

A namespace other than "silver" writes the same tables (and its own dq_batches) there; experiments use this to
measure the production code path without touching the silver layer.

Per batch of days:
  1. read the raw .json.gz files of the batch with the explicit schema (one task per file; gzip is not splittable)
  2. flatten into one narrow-ish projected frame (long text -> length / closing references), dedupe on event_id
  3. persist it (memory-and-disk) and write every silver table with dynamic partition overwrite (idempotent)
  4. append a data-quality record to lake.ops.dq_batches
"""
from __future__ import annotations

import argparse
from datetime import date, timedelta

from pyspark import StorageLevel
from pyspark.sql import DataFrame, functions as F

from bdsp.common import RAW_ROOT, emit, spark_session, timed
from bdsp.schema import EVENT

CLOSING_REF = r"(?i)(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\s*:?\s+#(\d+)"
FILE_RE = r"(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json\.gz"

TABLE_PROPS = ("'format-version'='2', 'write.parquet.compression-codec'='zstd', "
               "'write.distribution-mode'='hash', 'write.target-file-size-bytes'='134217728'")

COMMON = "event_id BIGINT, event_type STRING, created_at TIMESTAMP, repo_id BIGINT, actor_id BIGINT"

DDL = {
    "events": "event_id BIGINT, event_type STRING, created_at TIMESTAMP, event_date DATE, event_hour INT, "
              "actor_id BIGINT, actor_login STRING, is_bot BOOLEAN, repo_id BIGINT, repo_name STRING, "
              "repo_owner STRING, org_id BIGINT, org_login STRING, action STRING, src_hour TIMESTAMP",
    "push_events": f"{COMMON}, push_id BIGINT, ref STRING, branch STRING, size INT, distinct_size INT, "
                   "head_sha STRING, before_sha STRING",
    "pull_request_events": f"{COMMON}, action STRING, pr_number INT, pr_id BIGINT, pr_state STRING, merged BOOLEAN, "
                           "draft BOOLEAN, pr_created_at TIMESTAMP, pr_closed_at TIMESTAMP, pr_merged_at TIMESTAMP, "
                           "author_id BIGINT, author_association STRING, merged_by_id BIGINT, additions INT, "
                           "deletions INT, changed_files INT, commits INT, comments INT, review_comments INT, "
                           "base_ref STRING, head_repo_id BIGINT, is_cross_repo BOOLEAN, labels ARRAY<STRING>, "
                           "title_len INT, body_len INT, closing_refs ARRAY<INT>",
    "issues_events": f"{COMMON}, action STRING, issue_number INT, issue_id BIGINT, issue_state STRING, "
                     "state_reason STRING, issue_created_at TIMESTAMP, issue_closed_at TIMESTAMP, author_id BIGINT, "
                     "author_association STRING, comments INT, labels ARRAY<STRING>, title_len INT, body_len INT",
    "issue_comment_events": f"{COMMON}, action STRING, issue_number INT, is_pull_request BOOLEAN, issue_state STRING, "
                            "issue_author_id BIGINT, comment_id BIGINT, comment_author_id BIGINT, "
                            "author_association STRING, body_len INT, closing_refs ARRAY<INT>",
    "pr_review_events": f"{COMMON}, pr_number INT, pr_author_id BIGINT, review_id BIGINT, review_state STRING, "
                        "comment_id BIGINT, reviewer_id BIGINT, author_association STRING, submitted_at TIMESTAMP, "
                        "path STRING, body_len INT",
    "fork_events": f"{COMMON}, forkee_repo_id BIGINT, forkee_full_name STRING, language STRING, stargazers_count INT",
    "ref_events": f"{COMMON}, ref STRING, ref_type STRING, master_branch STRING, description_len INT",
    "release_events": f"{COMMON}, action STRING, release_id BIGINT, tag_name STRING, prerelease BOOLEAN, "
                      "published_at TIMESTAMP, asset_count INT",
    "misc_events": f"{COMMON}, action STRING, member_id BIGINT, page_count INT, comment_id BIGINT",
}
SORT = {"events": "event_type, repo_id"}  # default: repo_id, created_at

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


def ts(c):
    return F.to_timestamp(c)


def refs(c):
    return F.transform(F.regexp_extract_all(F.coalesce(c, F.lit("")), F.lit(CLOSING_REF), 1),
                       lambda x: x.cast("int"))


def flatten(raw: DataFrame) -> DataFrame:
    p = F.col("payload")
    pr, iss, cm, rv = p["pull_request"], p["issue"], p["comment"], p["review"]
    is_review_comment = F.col("type") == "PullRequestReviewCommentEvent"
    return raw.select(
        F.col("id").cast("bigint").alias("event_id"),
        F.col("type").alias("event_type"),
        ts("created_at").alias("created_at"),
        F.col("actor.id").alias("actor_id"), F.col("actor.login").alias("actor_login"),
        F.col("repo.id").alias("repo_id"), F.col("repo.name").alias("repo_name"),
        F.col("org.id").alias("org_id"), F.col("org.login").alias("org_login"),
        p["action"].alias("action"),
        F.input_file_name().alias("src_file"),
        F.to_timestamp(F.concat(F.regexp_extract(F.input_file_name(), FILE_RE, 1), F.lit(" "),
                                F.lpad(F.regexp_extract(F.input_file_name(), FILE_RE, 2), 2, "0")),
                       "yyyy-MM-dd HH").alias("src_hour"),
        # push
        p["push_id"].alias("push_id"), p["ref"].alias("ref"), p["size"].cast("int").alias("size"),
        p["distinct_size"].cast("int").alias("distinct_size"), p["head"].alias("head_sha"),
        p["before"].alias("before_sha"), p["ref_type"].alias("ref_type"),
        p["master_branch"].alias("master_branch"), F.length(p["description"]).alias("description_len"),
        # pull request (PullRequestEvent and review events share the pr object)
        F.coalesce(p["number"], pr["number"]).cast("int").alias("pr_number"), pr["id"].alias("pr_id"),
        pr["state"].alias("pr_state"), pr["merged"].alias("merged"), pr["draft"].alias("draft"),
        ts(pr["created_at"]).alias("pr_created_at"), ts(pr["closed_at"]).alias("pr_closed_at"),
        ts(pr["merged_at"]).alias("pr_merged_at"), pr["user"]["id"].alias("pr_author_id"),
        pr["author_association"].alias("pr_author_association"), pr["merged_by"]["id"].alias("merged_by_id"),
        pr["additions"].cast("int").alias("additions"), pr["deletions"].cast("int").alias("deletions"),
        pr["changed_files"].cast("int").alias("changed_files"), pr["commits"].cast("int").alias("pr_commits"),
        pr["comments"].cast("int").alias("pr_comments"), pr["review_comments"].cast("int").alias("review_comments"),
        pr["base"]["ref"].alias("base_ref"), pr["head"]["repo"]["id"].alias("head_repo_id"),
        F.transform(pr["labels"], lambda x: x["name"]).alias("pr_labels"),
        F.length(pr["title"]).alias("pr_title_len"), F.length(pr["body"]).alias("pr_body_len"),
        refs(pr["body"]).alias("pr_closing_refs"),
        # issue
        iss["number"].cast("int").alias("issue_number"), iss["id"].alias("issue_id"),
        iss["state"].alias("issue_state"), iss["state_reason"].alias("state_reason"),
        ts(iss["created_at"]).alias("issue_created_at"), ts(iss["closed_at"]).alias("issue_closed_at"),
        iss["user"]["id"].alias("issue_author_id"), iss["author_association"].alias("issue_author_association"),
        iss["comments"].cast("int").alias("issue_comments"),
        F.transform(iss["labels"], lambda x: x["name"]).alias("issue_labels"),
        F.length(iss["title"]).alias("issue_title_len"), F.length(iss["body"]).alias("issue_body_len"),
        iss["pull_request"].isNotNull().alias("is_pull_request"),
        # comment / review
        cm["id"].alias("comment_id"), cm["user"]["id"].alias("comment_author_id"),
        cm["author_association"].alias("comment_author_association"), F.length(cm["body"]).alias("comment_body_len"),
        refs(cm["body"]).alias("comment_closing_refs"), cm["path"].alias("path"),
        F.when(is_review_comment, cm["pull_request_review_id"]).otherwise(rv["id"]).alias("review_id"),
        rv["state"].alias("review_state"), ts(rv["submitted_at"]).alias("submitted_at"),
        F.when(is_review_comment, cm["user"]["id"]).otherwise(rv["user"]["id"]).alias("reviewer_id"),
        F.when(is_review_comment, cm["author_association"]).otherwise(rv["author_association"]).alias("review_assoc"),
        F.when(is_review_comment, F.length(cm["body"])).otherwise(F.length(rv["body"])).alias("review_body_len"),
        # fork / release / misc
        p["forkee"]["id"].alias("forkee_repo_id"), p["forkee"]["full_name"].alias("forkee_full_name"),
        p["forkee"]["language"].alias("language"), p["forkee"]["stargazers_count"].cast("int").alias("stargazers_count"),
        p["release"]["id"].alias("release_id"), p["release"]["tag_name"].alias("tag_name"),
        p["release"]["prerelease"].alias("prerelease"), ts(p["release"]["published_at"]).alias("published_at"),
        F.size(p["release"]["assets"]).alias("asset_count"),
        p["member"]["id"].alias("member_id"), F.size(p["pages"]).alias("page_count"),
        F.col("_corrupt_record").isNotNull().alias("is_corrupt"),
    )


def family_frames(x: DataFrame) -> dict[str, DataFrame]:
    c = ["event_id", "event_type", "created_at", "repo_id", "actor_id"]
    t = lambda name: x.where(F.col("event_type").isin(FAMILY_TYPES[name]))  # noqa: E731
    return {
        "events": x.select(
            "event_id", "event_type", "created_at", F.to_date("created_at").alias("event_date"),
            F.hour("created_at").alias("event_hour"), "actor_id", "actor_login",
            F.col("actor_login").endswith("[bot]").alias("is_bot"), "repo_id", "repo_name",
            F.split("repo_name", "/")[0].alias("repo_owner"), "org_id", "org_login", "action", "src_hour"),
        "push_events": t("push_events").select(
            *c, "push_id", "ref", F.regexp_replace("ref", "^refs/heads/", "").alias("branch"),
            "size", "distinct_size", "head_sha", "before_sha"),
        "pull_request_events": t("pull_request_events").select(
            *c, "action", "pr_number", "pr_id", "pr_state", "merged", "draft", "pr_created_at", "pr_closed_at",
            "pr_merged_at", F.col("pr_author_id").alias("author_id"),
            F.col("pr_author_association").alias("author_association"), "merged_by_id", "additions", "deletions",
            "changed_files", F.col("pr_commits").alias("commits"), F.col("pr_comments").alias("comments"),
            "review_comments", "base_ref", "head_repo_id",
            (F.col("head_repo_id") != F.col("repo_id")).alias("is_cross_repo"),
            F.col("pr_labels").alias("labels"), F.col("pr_title_len").alias("title_len"),
            F.col("pr_body_len").alias("body_len"), F.col("pr_closing_refs").alias("closing_refs")),
        "issues_events": t("issues_events").select(
            *c, "action", "issue_number", "issue_id", "issue_state", "state_reason", "issue_created_at",
            "issue_closed_at", F.col("issue_author_id").alias("author_id"),
            F.col("issue_author_association").alias("author_association"), F.col("issue_comments").alias("comments"),
            F.col("issue_labels").alias("labels"), F.col("issue_title_len").alias("title_len"),
            F.col("issue_body_len").alias("body_len")),
        "issue_comment_events": t("issue_comment_events").select(
            *c, "action", "issue_number", "is_pull_request", "issue_state", "issue_author_id", "comment_id",
            "comment_author_id", F.col("comment_author_association").alias("author_association"),
            F.col("comment_body_len").alias("body_len"), F.col("comment_closing_refs").alias("closing_refs")),
        "pr_review_events": t("pr_review_events").select(
            *c, "pr_number", "pr_author_id", "review_id", "review_state",
            F.when(F.col("event_type") == "PullRequestReviewCommentEvent", F.col("comment_id")).alias("comment_id"),
            "reviewer_id", F.col("review_assoc").alias("author_association"), "submitted_at", "path",
            F.col("review_body_len").alias("body_len")),
        "fork_events": t("fork_events").select(*c, "forkee_repo_id", "forkee_full_name", "language",
                                               "stargazers_count"),
        "ref_events": t("ref_events").select(*c, "ref", "ref_type", "master_branch", "description_len"),
        "release_events": t("release_events").select(*c, "action", "release_id", "tag_name", "prerelease",
                                                     "published_at", "asset_count"),
        "misc_events": t("misc_events").select(*c, "action", "member_id", "page_count", "comment_id"),
    }


def dq_table(namespace: str) -> str:
    return "lake.ops.dq_batches" if namespace == "silver" else f"lake.{namespace}.dq_batches"


def ensure_tables(spark, namespace: str = "silver") -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{namespace}")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.ops")
    for name, cols in DDL.items():
        table = f"lake.{namespace}.{name}"
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({cols}) USING iceberg "
                  f"PARTITIONED BY (days(created_at)) TBLPROPERTIES ({TABLE_PROPS})")
        spark.sql(f"ALTER TABLE {table} WRITE LOCALLY ORDERED BY {SORT.get(name, 'repo_id, created_at')}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {dq_table(namespace)} (batch_start DATE, batch_end DATE, files INT, "
              "raw_rows BIGINT, corrupt_rows BIGINT, duplicate_rows BIGINT, null_key_rows BIGINT, "
              "curated_rows BIGINT, rows_by_type MAP<STRING,BIGINT>, seconds MAP<STRING,DOUBLE>, "
              "run_ts TIMESTAMP) USING iceberg")


def day_paths(d0: date, d1: date) -> list[str]:
    out, d = [], d0
    while d <= d1:
        out.append(f"{RAW_ROOT}/year={d:%Y}/month={d:%m}/day={d:%d}/*.json.gz")
        d += timedelta(days=1)
    return out


def run_batch(spark, d0: date, d1: date, namespace: str = "silver", *,
              cache_level: StorageLevel = StorageLevel.MEMORY_AND_DISK) -> dict:
    t: dict = {}
    paths = day_paths(d0, d1)
    raw = (spark.read.schema(EVENT).option("mode", "PERMISSIVE")
           .option("columnNameOfCorruptRecord", "_corrupt_record").json(paths))
    flat = flatten(raw).persist(cache_level)
    with timed("parse_s", t):
        stats = flat.agg(F.count("*").alias("raw_rows"), F.sum(F.col("is_corrupt").cast("int")).alias("corrupt"),
                         F.countDistinct("event_id").alias("distinct_ids"),
                         F.sum((F.col("event_id").isNull() | F.col("repo_id").isNull() |
                                F.col("actor_id").isNull() | F.col("created_at").isNull()).cast("int"))
                         .alias("null_keys"),
                         F.countDistinct("src_file").alias("files")).first()
    clean = (flat.where(~F.col("is_corrupt") & F.col("event_id").isNotNull() & F.col("created_at").isNotNull())
             .dropDuplicates(["event_id"]))
    clean = clean.persist(cache_level)
    with timed("dedup_s", t):
        by_type = {r["event_type"]: r["count"] for r in clean.groupBy("event_type").count().collect()}
    flat.unpersist()
    for name, frame in family_frames(clean).items():
        with timed(f"write_{name}_s", t):
            frame.writeTo(f"lake.{namespace}.{name}").overwritePartitions()
    clean.unpersist()
    curated = sum(by_type.values())
    spark.createDataFrame(
        [(d0, d1, stats["files"], stats["raw_rows"], stats["corrupt"] or 0,
          stats["raw_rows"] - (stats["corrupt"] or 0) - stats["distinct_ids"], stats["null_keys"] or 0,
          curated, by_type, {k: float(v) for k, v in t.items()})],
        "batch_start date, batch_end date, files int, raw_rows bigint, corrupt_rows bigint, duplicate_rows bigint, "
        "null_key_rows bigint, curated_rows bigint, rows_by_type map<string,bigint>, seconds map<string,double>",
    ).withColumn("run_ts", F.current_timestamp()).writeTo(dq_table(namespace)).append()
    return {"batch": f"{d0}..{d1}", "files": stats["files"], "raw_rows": stats["raw_rows"], "curated": curated, **t}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True, type=date.fromisoformat)
    ap.add_argument("--end", required=True, type=date.fromisoformat)
    ap.add_argument("--batch-days", type=int, default=4)
    ap.add_argument("--namespace", default="silver")
    a = ap.parse_args()
    spark = spark_session("curate-silver")
    ensure_tables(spark, a.namespace)
    d = a.start
    while d <= a.end:
        e = min(d + timedelta(days=a.batch_days - 1), a.end)
        emit({"job": "curate-silver", **run_batch(spark, d, e, a.namespace)})
        d = e + timedelta(days=1)
    spark.stop()


if __name__ == "__main__":
    main()
