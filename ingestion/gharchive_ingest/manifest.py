"""Ingestion manifest in PostgreSQL (database `ops`): one row per hourly archive.

Work-queue semantics: workers claim rows with FOR UPDATE SKIP LOCKED and a lease. A row whose
lease expired (worker died) becomes claimable again, so killed pods never lose work.
"""
from __future__ import annotations

import os
import socket
from dataclasses import dataclass
from datetime import datetime

import psycopg

DDL = """
CREATE TABLE IF NOT EXISTS ingest_manifest (
    hour_utc      timestamptz PRIMARY KEY,
    url           text        NOT NULL,
    object_key    text        NOT NULL,
    status        text        NOT NULL DEFAULT 'pending',  -- pending|downloading|stored|missing|failed
    attempts      int         NOT NULL DEFAULT 0,
    worker        text,
    lease_until   timestamptz,
    bytes         bigint,
    sha256        text,
    events        bigint,
    download_s    double precision,
    last_error    text,
    plan_name     text,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ingest_manifest_status ON ingest_manifest (status);
"""

MAX_ATTEMPTS = 5


@dataclass
class Task:
    hour_utc: datetime
    url: str
    object_key: str
    attempts: int


def connect() -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get("OPS_DB_HOST", "postgres.storage.svc.cluster.local"),
        port=int(os.environ.get("OPS_DB_PORT", "5432")),
        dbname=os.environ.get("OPS_DB_NAME", "ops"),
        user=os.environ.get("OPS_DB_USER", "ops"),
        password=os.environ["OPS_PASSWORD"],
        autocommit=True,
    )


def ensure_schema(conn) -> None:
    conn.execute(DDL)


def add_hours(conn, rows: list[tuple[datetime, str, str]], plan_name: str) -> int:
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO ingest_manifest (hour_utc, url, object_key, plan_name) VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (hour_utc) DO NOTHING",
            [(h, u, k, plan_name) for h, u, k in rows],
        )
        return cur.rowcount


def claim(conn, lease_s: int) -> Task | None:
    worker = os.environ.get("HOSTNAME", socket.gethostname())
    row = conn.execute(
        """
        UPDATE ingest_manifest m
           SET status = 'downloading', worker = %s, attempts = m.attempts + 1,
               lease_until = now() + make_interval(secs => %s), updated_at = now()
         WHERE m.hour_utc = (
               SELECT hour_utc FROM ingest_manifest
                WHERE attempts < %s
                  AND (status IN ('pending', 'failed')
                       OR (status = 'downloading' AND lease_until < now()))
                ORDER BY hour_utc
                LIMIT 1
                FOR UPDATE SKIP LOCKED)
        RETURNING hour_utc, url, object_key, attempts
        """,
        (worker, lease_s, MAX_ATTEMPTS),
    ).fetchone()
    return Task(*row) if row else None


def finish(conn, t: Task, status: str, *, bytes_=None, sha256=None, events=None, download_s=None, error=None):
    conn.execute(
        """
        UPDATE ingest_manifest
           SET status = %s, bytes = coalesce(%s, bytes), sha256 = coalesce(%s, sha256),
               events = coalesce(%s, events), download_s = coalesce(%s, download_s),
               last_error = %s, lease_until = NULL, updated_at = now()
         WHERE hour_utc = %s
        """,
        (status, bytes_, sha256, events, download_s, error, t.hour_utc),
    )


def summary(conn) -> list[tuple]:
    return conn.execute(
        "SELECT status, count(*), coalesce(sum(bytes), 0)::bigint, coalesce(sum(events), 0)::bigint "
        "FROM ingest_manifest GROUP BY status ORDER BY status"
    ).fetchall()
