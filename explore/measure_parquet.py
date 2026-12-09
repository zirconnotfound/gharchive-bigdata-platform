"""W2 capacity estimate: measure Parquet footprint of candidate layer designs on a local sample.

Exploration only (single-node DuckDB). The production pipeline is Spark on Kubernetes.

Variants
  bronze_full    envelope (typed) + full payload kept as JSON text           -> lossless columnar copy
  silver_events  envelope only (typed, URLs dropped)                         -> shared event table
  silver_<type>  type-specific projections (long text -> length / parsed refs) -> per-type tables

Usage: python explore/measure_parquet.py --in ~/data/w1_sample --work ~/data/w2_measure --out explore/output/parquet_footprint.json
"""
from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

import duckdb

ENVELOPE = """
    CAST(j->>'$.id' AS BIGINT)                       AS event_id,
    j->>'$.type'                                     AS event_type,
    CAST(j->>'$.created_at' AS TIMESTAMP)            AS created_at,
    CAST(j->>'$.actor.id' AS BIGINT)                 AS actor_id,
    j->>'$.actor.login'                              AS actor_login,
    CAST(j->>'$.repo.id' AS BIGINT)                  AS repo_id,
    j->>'$.repo.name'                                AS repo_name,
    CAST(j->>'$.org.id' AS BIGINT)                   AS org_id,
    j->>'$.org.login'                                AS org_login
"""

REFS = r"""regexp_extract_all(coalesce({col}, ''), '(?i)(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\s*:?\s+#(\d+)', 1)"""

TYPE_TABLES = {
    "push": ("PushEvent", """
        CAST(j->>'$.payload.push_id' AS BIGINT) AS push_id,
        j->>'$.payload.ref' AS ref,
        CAST(j->>'$.payload.size' AS INT) AS size,
        CAST(j->>'$.payload.distinct_size' AS INT) AS distinct_size,
        j->>'$.payload.head' AS head_sha,
        j->>'$.payload.before' AS before_sha
    """),
    "pull_request": ("PullRequestEvent", """
        j->>'$.payload.action' AS action,
        CAST(j->>'$.payload.number' AS INT) AS pr_number,
        CAST(j->>'$.payload.pull_request.id' AS BIGINT) AS pr_id,
        j->>'$.payload.pull_request.state' AS pr_state,
        CAST(j->>'$.payload.pull_request.merged' AS BOOLEAN) AS merged,
        CAST(j->>'$.payload.pull_request.draft' AS BOOLEAN) AS draft,
        CAST(j->>'$.payload.pull_request.created_at' AS TIMESTAMP) AS pr_created_at,
        CAST(j->>'$.payload.pull_request.closed_at' AS TIMESTAMP) AS pr_closed_at,
        CAST(j->>'$.payload.pull_request.merged_at' AS TIMESTAMP) AS pr_merged_at,
        CAST(j->>'$.payload.pull_request.user.id' AS BIGINT) AS author_id,
        j->>'$.payload.pull_request.author_association' AS author_association,
        CAST(j->>'$.payload.pull_request.additions' AS INT) AS additions,
        CAST(j->>'$.payload.pull_request.deletions' AS INT) AS deletions,
        CAST(j->>'$.payload.pull_request.changed_files' AS INT) AS changed_files,
        CAST(j->>'$.payload.pull_request.commits' AS INT) AS commits,
        CAST(j->>'$.payload.pull_request.comments' AS INT) AS comments,
        CAST(j->>'$.payload.pull_request.review_comments' AS INT) AS review_comments,
        j->>'$.payload.pull_request.base.ref' AS base_ref,
        CAST(j->>'$.payload.pull_request.head.repo.id' AS BIGINT) AS head_repo_id,
        CAST(j->>'$.payload.pull_request.merged_by.id' AS BIGINT) AS merged_by_id,
        json_extract_string(j, '$.payload.pull_request.labels[*].name') AS labels,
        length(j->>'$.payload.pull_request.title') AS title_len,
        length(j->>'$.payload.pull_request.body') AS body_len,
        """ + REFS.format(col="j->>'$.payload.pull_request.body'") + """ AS closing_refs
    """),
    "issues": ("IssuesEvent", """
        j->>'$.payload.action' AS action,
        CAST(j->>'$.payload.issue.number' AS INT) AS issue_number,
        CAST(j->>'$.payload.issue.id' AS BIGINT) AS issue_id,
        j->>'$.payload.issue.state' AS issue_state,
        j->>'$.payload.issue.state_reason' AS state_reason,
        CAST(j->>'$.payload.issue.created_at' AS TIMESTAMP) AS issue_created_at,
        CAST(j->>'$.payload.issue.closed_at' AS TIMESTAMP) AS issue_closed_at,
        CAST(j->>'$.payload.issue.user.id' AS BIGINT) AS author_id,
        j->>'$.payload.issue.author_association' AS author_association,
        CAST(j->>'$.payload.issue.comments' AS INT) AS comments,
        json_extract_string(j, '$.payload.issue.labels[*].name') AS labels,
        length(j->>'$.payload.issue.title') AS title_len,
        length(j->>'$.payload.issue.body') AS body_len
    """),
    "issue_comment": ("IssueCommentEvent", """
        j->>'$.payload.action' AS action,
        CAST(j->>'$.payload.issue.number' AS INT) AS issue_number,
        (j->'$.payload.issue.pull_request') IS NOT NULL AS is_pull_request,
        j->>'$.payload.issue.state' AS issue_state,
        CAST(j->>'$.payload.issue.user.id' AS BIGINT) AS issue_author_id,
        CAST(j->>'$.payload.comment.id' AS BIGINT) AS comment_id,
        CAST(j->>'$.payload.comment.user.id' AS BIGINT) AS comment_author_id,
        j->>'$.payload.comment.author_association' AS author_association,
        length(j->>'$.payload.comment.body') AS body_len,
        """ + REFS.format(col="j->>'$.payload.comment.body'") + """ AS closing_refs
    """),
    "pr_review": ("PullRequestReviewEvent", """
        CAST(j->>'$.payload.pull_request.number' AS INT) AS pr_number,
        CAST(j->>'$.payload.pull_request.user.id' AS BIGINT) AS pr_author_id,
        CAST(j->>'$.payload.review.id' AS BIGINT) AS review_id,
        j->>'$.payload.review.state' AS review_state,
        CAST(j->>'$.payload.review.user.id' AS BIGINT) AS reviewer_id,
        j->>'$.payload.review.author_association' AS author_association,
        CAST(j->>'$.payload.review.submitted_at' AS TIMESTAMP) AS submitted_at,
        length(j->>'$.payload.review.body') AS body_len
    """),
    "pr_review_comment": ("PullRequestReviewCommentEvent", """
        CAST(j->>'$.payload.pull_request.number' AS INT) AS pr_number,
        CAST(j->>'$.payload.comment.id' AS BIGINT) AS comment_id,
        CAST(j->>'$.payload.comment.pull_request_review_id' AS BIGINT) AS review_id,
        CAST(j->>'$.payload.comment.user.id' AS BIGINT) AS comment_author_id,
        j->>'$.payload.comment.author_association' AS author_association,
        j->>'$.payload.comment.path' AS path,
        length(j->>'$.payload.comment.body') AS body_len
    """),
    "fork": ("ForkEvent", """
        CAST(j->>'$.payload.forkee.id' AS BIGINT) AS forkee_repo_id,
        j->>'$.payload.forkee.full_name' AS forkee_full_name,
        j->>'$.payload.forkee.language' AS language,
        CAST(j->>'$.payload.forkee.stargazers_count' AS INT) AS stargazers_count
    """),
    "create_delete": ("CreateEvent','DeleteEvent", """
        j->>'$.payload.ref' AS ref,
        j->>'$.payload.ref_type' AS ref_type,
        j->>'$.payload.master_branch' AS master_branch,
        length(j->>'$.payload.description') AS description_len
    """),
    "release": ("ReleaseEvent", """
        j->>'$.payload.action' AS action,
        CAST(j->>'$.payload.release.id' AS BIGINT) AS release_id,
        j->>'$.payload.release.tag_name' AS tag_name,
        CAST(j->>'$.payload.release.prerelease' AS BOOLEAN) AS prerelease,
        CAST(j->>'$.payload.release.published_at' AS TIMESTAMP) AS published_at,
        json_array_length(j->'$.payload.release.assets') AS asset_count
    """),
    "member_gollum_commitcomment": ("MemberEvent','GollumEvent','CommitCommentEvent", """
        j->>'$.payload.action' AS action,
        CAST(j->>'$.payload.member.id' AS BIGINT) AS member_id,
        json_array_length(j->'$.payload.pages') AS page_count,
        CAST(j->>'$.payload.comment.id' AS BIGINT) AS comment_id
    """),
}


def size_of(path: Path) -> int:
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) if path.is_dir() else path.stat().st_size


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--in", dest="inp", required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--threads", type=int, default=8)
    a = ap.parse_args()
    inp = Path(a.inp).expanduser()
    work = Path(a.work).expanduser()
    work.mkdir(parents=True, exist_ok=True)
    gz_bytes = sum(f.stat().st_size for f in inp.glob("*.json.gz"))

    con = duckdb.connect()
    con.execute(f"SET threads={a.threads}; SET memory_limit='8GB'; SET preserve_insertion_order=false; SET temp_directory='{work / 'tmp'}';")
    t0 = time.time()
    # View over the compressed files; each variant re-reads them (avoids materialising ~15 GB of JSON).
    con.execute(f"CREATE VIEW raw AS SELECT json AS j FROM read_ndjson_objects('{inp}/*.json.gz')")
    stage_s = time.time() - t0
    n = con.execute("SELECT count(*) FROM raw").fetchone()[0]

    results = {}

    def write(name: str, sql: str, codec: str = "zstd"):
        out = work / f"{name}.{codec}.parquet"
        t = time.time()
        con.execute(f"COPY ({sql}) TO '{out}' (FORMAT parquet, COMPRESSION {codec}, ROW_GROUP_SIZE 100000)")
        rows = con.execute(f"SELECT count(*) FROM '{out}'").fetchone()[0]
        results[f"{name}.{codec}"] = {"bytes": size_of(out), "rows": rows, "write_s": round(time.time() - t, 1)}
        print(name, codec, results[f"{name}.{codec}"], flush=True)

    write("bronze_full", f"SELECT {ENVELOPE}, CAST(j->'$.payload' AS VARCHAR) AS payload_json FROM raw")
    write("bronze_full", f"SELECT {ENVELOPE}, CAST(j->'$.payload' AS VARCHAR) AS payload_json FROM raw", "snappy")
    # Silver variants are derived from the bronze Parquet copy: envelope columns are already typed and
    # the payload JSON is parsed only for rows of the relevant event type (bounded memory).
    con.execute(f"CREATE VIEW b AS SELECT * FROM '{work}/bronze_full.zstd.parquet'")
    env_cols = "event_id, event_type, created_at, actor_id, actor_login, repo_id, repo_name, org_id, org_login"
    write("silver_events", f"SELECT {env_cols}, CAST(payload_json AS JSON)->>'$.action' AS action FROM b ORDER BY event_type, created_at")
    for name, (types, cols) in TYPE_TABLES.items():
        pcols = (cols.replace("j->>'$.payload.", "p->>'$.").replace("j->'$.payload.", "p->'$.")
                 .replace("json_extract_string(j, '$.payload.", "json_extract_string(p, '$."))
        # Step 1: streaming projection (no sort) into a narrow temp table; step 2: sorted write.
        con.execute("DROP TABLE IF EXISTS t")
        con.execute(f"CREATE TEMP TABLE t AS SELECT event_id, event_type, created_at, repo_id, actor_id, {pcols} "
                    f"FROM (SELECT event_id, event_type, created_at, repo_id, actor_id, "
                    f"CAST(payload_json AS JSON) AS p FROM b WHERE event_type IN ('{types}'))")
        write(f"silver_{name}", "SELECT * FROM t ORDER BY repo_id, created_at")

    silver_total = sum(v["bytes"] for k, v in results.items() if k.startswith("silver_"))
    summary = {
        "sample_events": n, "sample_gz_bytes": gz_bytes, "stage_seconds": round(stage_s, 1),
        "variants": results,
        "silver_total_bytes": silver_total,
        "ratios_vs_gz": {k: round(v["bytes"] / gz_bytes, 4) for k, v in results.items()},
        "silver_total_ratio_vs_gz": round(silver_total / gz_bytes, 4),
    }
    Path(a.out).write_text(json.dumps(summary, indent=1), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ("sample_events", "silver_total_bytes", "silver_total_ratio_vs_gz", "ratios_vs_gz")}, indent=1))


if __name__ == "__main__":
    main()
