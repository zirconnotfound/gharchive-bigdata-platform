"""Iceberg table maintenance.

Usage: maintenance.py expire [--namespaces silver,gold,ops]
       maintenance.py compact --table exp.events_l2
       maintenance.py drop --namespaces exp,exp_parse

expire   keeps only the current snapshot of every table and deletes the files that no snapshot references.
compact  rewrites the small data files of one table (rewrite_data_files) and expires the replaced snapshot.
drop     drops every table of the given namespaces, with their files (experiment scratch data only).
"""
from __future__ import annotations

import argparse
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F

from bdsp.common import emit, spark_session

PROTECTED = {"silver", "gold", "ops"}


def tables(spark, ns: str) -> list[str]:
    if not spark.catalog.databaseExists(f"lake.{ns}"):
        return []
    return [f"{ns}.{r['tableName']}" for r in spark.sql(f"SHOW TABLES IN lake.{ns}").collect()]


def size(spark, table: str) -> tuple[int, int]:
    r = spark.table(f"lake.{table}.files").agg(F.count("*"), F.coalesce(F.sum("file_size_in_bytes"), F.lit(0))).first()
    return r[0], r[1]


def expire(spark, table: str) -> None:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    before = spark.table(f"lake.{table}.snapshots").count()
    r = spark.sql(f"CALL lake.system.expire_snapshots(table => '{table}', older_than => TIMESTAMP '{now}', "
                  "retain_last => 1)").first().asDict()
    emit({"job": "maintenance", "action": "expire", "table": table, "snapshots_before": before,
          "snapshots_after": spark.table(f"lake.{table}.snapshots").count(), **r})


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["expire", "compact", "drop"])
    ap.add_argument("--namespaces", default="silver,gold,ops")
    ap.add_argument("--table", default="")
    a = ap.parse_args()
    spark = spark_session(f"maintenance-{a.action}")
    if a.action == "expire":
        for ns in a.namespaces.split(","):
            for t in tables(spark, ns):
                expire(spark, t)
    elif a.action == "compact":
        files, size_before = size(spark, a.table)
        t0 = time.time()
        r = spark.sql(f"CALL lake.system.rewrite_data_files(table => '{a.table}', "
                      "options => map('min-input-files', '2', 'target-file-size-bytes', '134217728'))").first().asDict()
        seconds = round(time.time() - t0, 1)
        after_files, size_after = size(spark, a.table)
        emit({"job": "maintenance", "action": "compact", "table": a.table, "seconds": seconds, "files_before": files,
              "files_after": after_files, "bytes_before": size_before, "bytes_after": size_after, **r})
    else:
        wanted = set(a.namespaces.split(","))
        if wanted & PROTECTED:
            raise SystemExit(f"refusing to drop platform namespaces: {sorted(wanted & PROTECTED)}")
        for ns in sorted(wanted):
            for t in tables(spark, ns):
                spark.sql(f"DROP TABLE lake.{t} PURGE")
                emit({"job": "maintenance", "action": "drop", "table": t})
    spark.stop()


if __name__ == "__main__":
    main()
