"""Shared Spark helpers: session creation and run metadata."""
from __future__ import annotations

import json
import os
import time
from contextlib import contextmanager

from pyspark.sql import SparkSession

RAW_ROOT = os.environ.get("RAW_ROOT", "s3a://gh-raw")
# Platform Spark settings (S3A endpoint, Iceberg catalog, AQE, event log). Not named spark-defaults.conf on
# purpose: the Spark Operator submits with --properties-file, and Spark 3.5 then ignores spark-defaults.conf.
CONF_FILE = os.environ.get("BDSP_SPARK_CONF", "/opt/bdsp/conf/bdsp-spark.conf")


def load_conf(path: str = CONF_FILE) -> dict[str, str]:
    out: dict[str, str] = {}
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line and not line.startswith("#"):
                k, _, v = line.partition(" ")
                out[k] = v.strip()
    return out


def spark_session(app: str, extra: dict | None = None) -> SparkSession:
    b = SparkSession.builder.appName(app)
    for k, v in load_conf().items():
        b = b.config(k, v)
    # Secret values are injected from Kubernetes Secrets as environment variables.
    if pw := os.environ.get("ICEBERG_PASSWORD"):
        b = b.config("spark.sql.catalog.lake.jdbc.password", pw)
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    return b.getOrCreate()


@contextmanager
def timed(label: str, sink: dict):
    t0 = time.time()
    yield
    sink[label] = round(time.time() - t0, 3)


def emit(record: dict) -> None:
    """Single-line JSON marker that experiment harnesses grep from driver logs."""
    print("BDSP_RESULT " + json.dumps(record, default=str), flush=True)
