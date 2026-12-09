"""S3 access (SeaweedFS S3 gateway) and bucket initialisation."""
from __future__ import annotations

import os

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

RAW_BUCKET = os.environ.get("RAW_BUCKET", "gh-raw")
LAKE_BUCKETS = ("gh-lake", "spark-logs")
RAW_RETENTION_DAYS = int(os.environ.get("RAW_RETENTION_DAYS", "180"))


def client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_ENDPOINT", "http://s3.storage.svc.cluster.local:8333"),
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name="us-east-1",
        config=Config(retries={"max_attempts": 5, "mode": "standard"}, s3={"addressing_style": "path"}),
    )


def head(s3, bucket: str, key: str) -> dict | None:
    try:
        return s3.head_object(Bucket=bucket, Key=key)
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def _bucket_exists(s3, b: str) -> bool:
    try:
        s3.head_bucket(Bucket=b)
        return True
    except ClientError:
        return False


def init_buckets(s3) -> None:
    """Raw bucket: Object Lock + default GOVERNANCE retention (D-021). Lake buckets: plain."""
    if not _bucket_exists(s3, RAW_BUCKET):
        s3.create_bucket(Bucket=RAW_BUCKET, ObjectLockEnabledForBucket=True)
        print(f"created {RAW_BUCKET} (object lock)")
    s3.put_object_lock_configuration(
        Bucket=RAW_BUCKET,
        ObjectLockConfiguration={"ObjectLockEnabled": "Enabled",
                                 "Rule": {"DefaultRetention": {"Mode": "GOVERNANCE", "Days": RAW_RETENTION_DAYS}}},
    )
    for b in LAKE_BUCKETS:
        if not _bucket_exists(s3, b):
            s3.create_bucket(Bucket=b)
            print(f"created {b}")
    # Spark event-log directory must exist before any application starts (S3A has no implicit mkdir here).
    s3.put_object(Bucket="spark-logs", Key="events/", Body=b"")
    print("buckets:", [b["Name"] for b in s3.list_buckets()["Buckets"]])
    print("raw lock:", s3.get_object_lock_configuration(Bucket=RAW_BUCKET)["ObjectLockConfiguration"])
