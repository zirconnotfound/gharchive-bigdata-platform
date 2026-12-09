"""Environment smoke test: S3A read of raw archives, Iceberg write/read through the JDBC catalog."""
from pyspark.sql import functions as F

from bdsp.common import RAW_ROOT, emit, spark_session, timed

spark = spark_session("smoke-test")
t: dict = {}
with timed("raw_count_s", t):
    raw = spark.read.text(f"{RAW_ROOT}/year=2025/month=07/day=01/")
    n_lines = raw.count()
with timed("iceberg_write_s", t):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.ops")
    (raw.select(F.get_json_object("value", "$.type").alias("event_type"))
        .groupBy("event_type").count()
        .writeTo("lake.ops.smoke_type_counts").using("iceberg").createOrReplace())
with timed("iceberg_read_s", t):
    rows = spark.table("lake.ops.smoke_type_counts").orderBy(F.desc("count")).collect()
emit({"job": "smoke-test", "raw_lines": n_lines, "types": {r.event_type: r["count"] for r in rows},
      "executors": spark.sparkContext.getConf().get("spark.executor.instances", "?"), **t})
spark.stop()
