"""Build the E1 storage-format datasets under s3://gh-lake/exp (one app, not part of any latency measurement).

All datasets hold the same events and live on the same storage tier, so that only the format differs:
  raw-gz/     the original .json.gz archives of the week (byte copy)
  json/       the same archives of the first two days, decompressed (one text file per archive)
  payload/    envelope columns + payload as JSON text, Parquet zstd, no table format
  parquet/    typed silver projection (events, pull_request_events), Parquet zstd, no table format
  lake.exp.events_week / pull_request_events_week   the same projection as Iceberg tables
Each dataset emits a record with its object count, bytes, rows and write time.
"""
from __future__ import annotations

import time
from datetime import date, timedelta

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from bdsp.common import emit, spark_session
from bdsp.schema import EVENT
from curate_silver import DDL, TABLE_PROPS, day_paths

WEEK = (date(2025, 7, 7), date(2025, 7, 13))
JSON_DAYS = (date(2025, 7, 7), date(2025, 7, 8))
ROOT = "s3a://gh-lake/exp"


def fs_for(spark, path: str):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()), p


def usage(spark, path: str) -> dict:
    fs, p = fs_for(spark, path)
    it, objects, size = fs.listFiles(p, True), 0, 0
    while it.hasNext():
        st = it.next()
        if st.getLen() > 0:
            objects, size = objects + 1, size + st.getLen()
    return {"objects": objects, "bytes": size}


def record(name: str, t0: float, **kv) -> None:
    emit({"job": "exp-prepare", "dataset": name, "seconds": round(time.time() - t0, 1), **kv})


def copy_raw(spark) -> None:
    t0, jvm = time.time(), spark._jvm
    dst_fs, dst = fs_for(spark, f"{ROOT}/raw-gz")
    dst_fs.delete(dst, True)
    for pattern in day_paths(*WEEK):
        src_fs, src = fs_for(spark, pattern)
        for st in src_fs.globStatus(src):
            jvm.org.apache.hadoop.fs.FileUtil.copy(src_fs, st.getPath(), dst_fs,
                                                   jvm.org.apache.hadoop.fs.Path(dst, st.getPath().getName()),
                                                   False, spark._jsc.hadoopConfiguration())
    record("raw-gz", t0, **usage(spark, f"{ROOT}/raw-gz"))


def decompress(spark) -> None:
    t0, d = time.time(), JSON_DAYS[0]
    paths = []
    while d <= JSON_DAYS[1]:
        paths.append(f"{ROOT}/raw-gz/{d:%Y-%m-%d}-*.json.gz")
        d += timedelta(days=1)
    # One task per input file (gzip cannot be split); no repartitioning, so lines stay unchanged.
    spark.conf.set("spark.sql.files.openCostInBytes", str(1 << 30))
    spark.read.text(paths).write.mode("overwrite").text(f"{ROOT}/json")
    spark.conf.unset("spark.sql.files.openCostInBytes")
    record("json", t0, **usage(spark, f"{ROOT}/json"))


def payload_parquet(spark) -> None:
    t0 = time.time()
    schema = StructType([StructField("payload", StringType()) if f.name == "payload" else f
                         for f in EVENT.fields if f.name != "_corrupt_record"])
    df = spark.read.schema(schema).json(f"{ROOT}/raw-gz/*.json.gz").select(
        F.col("id").cast("bigint").alias("event_id"), F.col("type").alias("event_type"),
        F.to_timestamp("created_at").alias("created_at"), F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("actor_login"), F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"), F.col("org.id").alias("org_id"), "payload")
    df.write.mode("overwrite").option("compression", "zstd").parquet(f"{ROOT}/payload")
    out = spark.read.parquet(f"{ROOT}/payload")
    record("payload", t0, rows=out.count(), **usage(spark, f"{ROOT}/payload"))


def columnar(spark) -> None:
    window = ((F.col("created_at") >= F.lit(str(WEEK[0])).cast("timestamp")) &
              (F.col("created_at") < F.lit(str(WEEK[1] + timedelta(1))).cast("timestamp")))
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.exp")
    for name, sort in [("events", "event_type, repo_id"), ("pull_request_events", "repo_id, created_at")]:
        src = spark.table(f"lake.silver.{name}").where(window)
        t0 = time.time()
        out = src if "event_date" in src.columns else src.withColumn("event_date", F.to_date("created_at"))
        # One file per day and the same sort order as the Iceberg table, so that only the table layer differs.
        (out.repartition("event_date").sortWithinPartitions("event_date", *sort.split(", "))
         .write.mode("overwrite").option("compression", "zstd").partitionBy("event_date")
         .parquet(f"{ROOT}/parquet/{name}"))
        record(f"parquet/{name}", t0, rows=spark.read.parquet(f"{ROOT}/parquet/{name}").count(),
               **usage(spark, f"{ROOT}/parquet/{name}"))
        t0 = time.time()
        table = f"lake.exp.{name}_week"
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        spark.sql(f"CREATE TABLE {table} ({DDL[name]}) USING iceberg PARTITIONED BY (days(created_at)) "
                  f"TBLPROPERTIES ({TABLE_PROPS})")
        spark.sql(f"ALTER TABLE {table} WRITE LOCALLY ORDERED BY {sort}")
        src.writeTo(table).append()
        files = spark.table(f"{table}.files").agg(F.count("*"), F.sum("file_size_in_bytes")).first()
        meta = usage(spark, f"s3a://gh-lake/warehouse/exp/{name}_week/metadata")
        record(f"iceberg/{name}", t0, rows=spark.table(table).count(), objects=files[0], bytes=files[1],
               metadata_bytes=meta["bytes"])


def main() -> None:
    # Same physical timestamp type as the Iceberg tables (Spark's default for plain Parquet is INT96).
    spark = spark_session("exp-prepare", {"spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS"})
    copy_raw(spark)
    decompress(spark)
    payload_parquet(spark)
    columnar(spark)
    spark.stop()


if __name__ == "__main__":
    main()
