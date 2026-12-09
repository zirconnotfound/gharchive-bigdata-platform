"""One measured experiment run (W10-W11): one workload, one data source, one Spark application.

Workloads
  parse   W-PARSE: raw .json.gz -> curated tables (the production code of curate_silver) in namespace exp_parse
  wagg    W-AGG: weekly repository activity, exact distinct contributors, growth z-score vs a 4-week baseline
  q1      events per day and type
  q2      top 100 repositories by distinct human contributors in the date range
  q4      weekly pull-request merge rate and median time to merge, organisation-owned repositories
  write   write silver.events into a table with the given partition layout (E3); L1F is L1 written as 24
          unclustered slices, which produces many small files (input of the compaction measurement)

Sources (q1, q2, q4, wagg)
  silver              lake.silver.*
  iceberg:<ns>:<sfx>  lake.<ns>.events<sfx> and lake.<ns>.pull_request_events<sfx>
  events:<ns>.<table> lake.<ns>.<table> for events, lake.silver.pull_request_events for pull requests
  parquet:<dir>       <dir>/events and <dir>/pull_request_events (plain Parquet)
  payload:<dir>       envelope columns plus the payload as JSON text (plain Parquet)
  raw:<glob>          GH Archive JSON (gzip or plain) read with the explicit schema
  raw-inferred:<glob> the same files read with schema inference

The run waits for all executors, then times only the workload. It prints one BDSP_RESULT record holding the
duration, a fingerprint of the result and the stage and executor metrics.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import time
from datetime import date, timedelta

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from bdsp import metrics
from bdsp.common import emit, spark_session
from bdsp.schema import EVENT
from build_gold import CONTRIBUTION
from curate_silver import DDL, ensure_tables, run_batch

PARSE_NS = "exp_parse"
LAYOUTS = {"L1": "days(created_at)", "L2": "days(created_at), event_type",
           "L3": "months(created_at), bucket(16, repo_id)", "L1F": "days(created_at)"}


def in_range(df: DataFrame, a) -> DataFrame:
    if not a.start:
        return df
    return df.where((F.col("created_at") >= F.lit(a.start).cast("timestamp")) &
                    (F.col("created_at") < F.date_add(F.lit(a.end).cast("date"), 1).cast("timestamp")))


# ---------------------------------------------------------------------------------------------- sources
def raw_views(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    pr = F.col("payload")["pull_request"]
    events = df.select(
        F.col("id").cast("bigint").alias("event_id"), F.col("type").alias("event_type"),
        F.to_timestamp("created_at").alias("created_at"), F.to_date(F.to_timestamp("created_at")).alias("event_date"),
        F.col("actor.id").alias("actor_id"), F.col("actor.login").endswith("[bot]").alias("is_bot"),
        F.col("repo.id").alias("repo_id"), F.col("repo.name").alias("repo_name"), F.col("org.id").alias("org_id"),
        F.col("payload.action").alias("action"))
    pulls = df.where(F.col("type") == "PullRequestEvent").select(
        F.col("id").cast("bigint").alias("event_id"), F.to_timestamp("created_at").alias("created_at"),
        pr["merged"].alias("merged"), F.to_timestamp(pr["created_at"]).alias("pr_created_at"),
        F.to_timestamp(pr["merged_at"]).alias("pr_merged_at"))
    return events, pulls


def payload_views(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    body = F.from_json("payload", "action string, pull_request struct<merged boolean, created_at string, "
                                  "merged_at string>")
    events = df.select("event_id", "event_type", "created_at", F.to_date("created_at").alias("event_date"),
                       "actor_id", F.col("actor_login").endswith("[bot]").alias("is_bot"), "repo_id", "repo_name",
                       "org_id", F.get_json_object("payload", "$.action").alias("action"))
    pulls = (df.where(F.col("event_type") == "PullRequestEvent").withColumn("p", body)
             .select("event_id", "created_at", F.col("p.pull_request.merged").alias("merged"),
                     F.to_timestamp("p.pull_request.created_at").alias("pr_created_at"),
                     F.to_timestamp("p.pull_request.merged_at").alias("pr_merged_at")))
    return events, pulls


def views(spark: SparkSession, source: str) -> tuple[DataFrame, DataFrame]:
    kind, _, arg = source.partition(":")
    if kind == "silver":
        return spark.table("lake.silver.events"), spark.table("lake.silver.pull_request_events")
    if kind == "iceberg":
        ns, _, suffix = arg.partition(":")
        return spark.table(f"lake.{ns}.events{suffix}"), spark.table(f"lake.{ns}.pull_request_events{suffix}")
    if kind == "events":
        return spark.table(f"lake.{arg}"), spark.table("lake.silver.pull_request_events")
    if kind == "parquet":
        return spark.read.parquet(f"{arg}/events"), spark.read.parquet(f"{arg}/pull_request_events")
    if kind == "payload":
        return payload_views(spark.read.parquet(arg))
    if kind == "raw":
        return raw_views(spark.read.schema(EVENT).json(arg))
    if kind == "raw-inferred":
        return raw_views(spark.read.json(arg))
    raise SystemExit(f"unknown source {source}")


# ---------------------------------------------------------------------------------------------- workloads
def q1(events, pulls):
    return events.groupBy("event_date", "event_type").agg(F.count("*").alias("events"))


def q2(events, pulls):
    return (events.where(~F.col("is_bot") & F.col("event_type").isin(CONTRIBUTION))
            .groupBy("repo_id").agg(F.max("repo_name").alias("repo_name"),
                                    F.countDistinct("actor_id").alias("contributors"), F.count("*").alias("events"))
            .orderBy(F.desc("contributors"), "repo_id").limit(100))


def q4(events, pulls):
    org = (events.where((F.col("event_type") == "PullRequestEvent") & F.col("org_id").isNotNull() &
                        (F.col("action") == "closed")).select("event_id"))
    seconds = F.unix_timestamp("pr_merged_at") - F.unix_timestamp("pr_created_at")
    closed = pulls.join(org, "event_id").select(F.to_date(F.date_trunc("week", "created_at")).alias("week"),
                                               "merged", seconds.alias("seconds"))
    w = Window.partitionBy("week", "merged")
    ranked = closed.withColumn("rn", F.row_number().over(w.orderBy("seconds"))).withColumn("n", F.count("*").over(w))
    median = F.when(F.col("merged") & (F.col("rn") == F.floor((F.col("n") + 1) / 2)), F.col("seconds") / 3600.0)
    return (ranked.groupBy("week").agg(
        F.count("*").alias("closed_prs"), F.sum(F.col("merged").cast("int")).alias("merged_prs"),
        F.avg(F.col("merged").cast("double")).alias("merge_rate"), F.max(median).alias("median_hours")))


def wagg(events, pulls):
    week = F.to_date(F.date_trunc("week", "created_at"))
    contributor = F.when(~F.col("is_bot") & F.col("event_type").isin(CONTRIBUTION), F.col("actor_id"))
    weekly = events.groupBy(week.alias("week_start"), "repo_id").agg(
        F.max("repo_name").alias("repo_name"), F.count("*").alias("events"),
        F.sum((F.col("event_type") == "WatchEvent").cast("int")).alias("stars"),
        F.countDistinct(contributor).alias("contributors"))
    weekly = weekly.withColumn("week_idx", (F.datediff("week_start", F.lit(date(2025, 6, 30))) / 7).cast("int"))
    base = Window.partitionBy("repo_id").orderBy("week_idx").rangeBetween(-4, -1)
    for m in ["stars", "contributors"]:
        mean = F.coalesce(F.sum(m).over(base), F.lit(0)) / 4
        sq = F.coalesce(F.sum(F.col(m).cast("double") * F.col(m)).over(base), F.lit(0.0)) / 4
        std = F.sqrt(F.greatest(sq - mean * mean, F.lit(0.0)))
        weekly = weekly.withColumn(f"{m}_z", (F.col(m) - mean) / F.greatest(std, F.sqrt(mean), F.lit(1.0)))
    return weekly


def small_fingerprint(df: DataFrame) -> tuple[int, str]:
    rows = sorted(json.dumps([round(v, 6) if isinstance(v, float) else v for v in r], default=str)
                  for r in df.collect())
    return len(rows), hashlib.sha256("\n".join(rows).encode()).hexdigest()[:16]


def large_fingerprint(df: DataFrame) -> tuple[int, str]:
    cols = [F.round(c, 6) if t == "double" else F.col(c) for c, t in df.dtypes]
    r = df.agg(F.count("*").alias("n"), F.sum(F.xxhash64(*cols).cast("decimal(38,0)")).alias("h")).first()
    return r["n"], str(r["h"])


def run_query(spark, a) -> dict:
    events, pulls = views(spark, a.source)  # reading file listings / inferring the schema is part of the query
    events, pulls = in_range(events, a), in_range(pulls, a)
    if a.workload == "wagg":
        n, fp = large_fingerprint(wagg(events, pulls))
    else:
        n, fp = small_fingerprint({"q1": q1, "q2": q2, "q4": q4}[a.workload](events, pulls))
    return {"result_rows": n, "fingerprint": fp}


def run_parse(spark, a) -> dict:
    d, end = date.fromisoformat(a.start), date.fromisoformat(a.end)
    cache_level = StorageLevel.DISK_ONLY if a.parse_cache == "disk" else StorageLevel.MEMORY_AND_DISK
    batches = []
    while d <= end:
        e = min(d + timedelta(days=a.batch_days - 1), end)
        batches.append(run_batch(spark, d, e, PARSE_NS, cache_level=cache_level))
        d = e + timedelta(days=1)
    return {"files": sum(b["files"] for b in batches), "raw_rows": sum(b["raw_rows"] for b in batches),
            "result_rows": sum(b["curated"] for b in batches), "batches": len(batches),
            "parse_cache": a.parse_cache,
            "phase_s": {k: round(sum(b[k] for b in batches), 1) for k in batches[0] if k.endswith("_s")}}


def parse_fingerprint(spark) -> str:
    parts = []
    for name in DDL:
        t = spark.table(f"lake.{PARSE_NS}.{name}")
        n, h = large_fingerprint(t.select("event_id", "event_type", "repo_id"))
        parts.append(f"{name}:{n}:{h}")
    return hashlib.sha256("|".join(parts).encode()).hexdigest()[:16]


def drop_namespace(spark, ns: str) -> None:
    if not spark.catalog.databaseExists(f"lake.{ns}"):
        return
    for r in spark.sql(f"SHOW TABLES IN lake.{ns}").collect():
        spark.sql(f"DROP TABLE lake.{ns}.{r['tableName']} PURGE")


def file_stats(spark, table: str) -> dict:
    f = spark.table(f"{table}.files")
    r = f.agg(F.count("*").alias("files"), F.sum("file_size_in_bytes").alias("bytes"),
              F.min("file_size_in_bytes").alias("min"), F.max("file_size_in_bytes").alias("max"),
              F.percentile_approx("file_size_in_bytes", [0.5, 0.95], 10000).alias("pct"),
              F.sum((F.col("file_size_in_bytes") < 8 * 1024 * 1024).cast("int")).alias("small")).first()
    p = spark.table(f"{table}.partitions").agg(
        F.count("*").alias("n"), F.avg("total_data_file_size_in_bytes").alias("mean"),
        F.stddev_pop("total_data_file_size_in_bytes").alias("std"),
        F.max("total_data_file_size_in_bytes").alias("max")).first()
    return {"files": r["files"], "bytes": r["bytes"], "file_bytes_min": r["min"], "file_bytes_p50": r["pct"][0],
            "file_bytes_p95": r["pct"][1], "file_bytes_max": r["max"], "files_under_8mb": r["small"],
            "partitions": p["n"], "partition_bytes_cv": p["std"] / p["mean"], "partition_bytes_max": p["max"]}


def run_write(spark, a) -> dict:
    table = f"lake.exp.events_{a.layout.lower()}"
    fragmented = a.layout == "L1F"
    distribution = "none" if fragmented else "hash"
    # A fanout writer keeps one open Parquet writer per day in every task (92 days) and exhausts the executor heap.
    # With it disabled each task sorts its rows by partition and writes one file at a time.
    fanout = ", 'write.spark.fanout.enabled'='false'" if fragmented else ""
    spark.sql(f"CREATE TABLE {table} ({DDL['events']}) USING iceberg PARTITIONED BY ({LAYOUTS[a.layout]}) "
              f"TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd', "
              f"'write.distribution-mode'='{distribution}', 'write.target-file-size-bytes'='134217728'{fanout})")
    source = in_range(spark.table("lake.silver.events"), a)
    if fragmented:
        # Every one of the 24 slices holds rows of all days and writes its own file per day.
        source = source.repartition(24)
        spark.conf.set("spark.sql.iceberg.distribution-mode", "none")
    else:
        spark.sql(f"ALTER TABLE {table} WRITE LOCALLY ORDERED BY event_type, repo_id")
    source.writeTo(table).append()
    return {"table": table}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workload", required=True, choices=["parse", "wagg", "q1", "q2", "q4", "write"])
    ap.add_argument("--source", default="silver")
    ap.add_argument("--start", default="")
    ap.add_argument("--end", default="")
    ap.add_argument("--batch-days", type=int, default=4)
    ap.add_argument("--parse-cache", choices=["memory-and-disk", "disk"], default="memory-and-disk")
    ap.add_argument("--layout", choices=list(LAYOUTS))
    ap.add_argument("--executors", type=int, required=True)
    a = ap.parse_args()
    spark = spark_session(f"exp-{a.workload}")
    # Preparation that is not measured.
    if a.workload == "parse":
        drop_namespace(spark, PARSE_NS)
        ensure_tables(spark, PARSE_NS)
    if a.workload == "write":
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.exp")
        spark.sql(f"DROP TABLE IF EXISTS lake.exp.events_{a.layout.lower()} PURGE")
    startup = metrics.wait_for_executors(spark, a.executors)
    before = metrics.stage_ids(spark)
    started = time.time()
    result = {"parse": run_parse, "write": run_write}.get(a.workload, run_query)(spark, a)
    seconds = round(time.time() - started, 3)
    m = metrics.collect(spark, before)
    # Checks and clean-up that are not measured.
    if a.workload == "parse":
        result["fingerprint"] = parse_fingerprint(spark)
        drop_namespace(spark, PARSE_NS)
    if a.workload == "write":
        result.update(file_stats(spark, result["table"]))
    emit({"job": "exp-bench", "workload": a.workload, "source": a.source, "layout": a.layout, "start": a.start,
          "end": a.end, "executors": a.executors, "app_id": spark.sparkContext.applicationId,
          "executor_wait_s": startup, "started_epoch": started, "seconds": seconds, **result, "metrics": m})
    spark.stop()


if __name__ == "__main__":
    main()
