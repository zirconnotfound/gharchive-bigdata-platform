"""Download worker: claim → (skip if already stored) → download → verify → upload → record."""
from __future__ import annotations

import gzip
import hashlib
import os
import tempfile
import time
import urllib.error
import urllib.request

from . import manifest
from .sampling import USER_AGENT
from .storage import RAW_BUCKET, client, head

CHUNK = 1 << 20


def _download(url: str, path: str) -> tuple[int, str, float]:
    t0 = time.time()
    sha = hashlib.sha256()
    n = 0
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=120) as r, open(path, "wb") as f:
        expected = int(r.headers.get("Content-Length", -1))
        while chunk := r.read(CHUNK):
            f.write(chunk)
            sha.update(chunk)
            n += len(chunk)
    if expected >= 0 and n != expected:
        raise IOError(f"short read {n} != {expected}")
    return n, sha.hexdigest(), time.time() - t0


def _verify_gzip(path: str) -> int:
    """Full decompression check; returns the number of JSON lines (events)."""
    lines, last = 0, b"\n"
    with gzip.open(path, "rb") as g:
        while block := g.read(8 * CHUNK):
            lines += block.count(b"\n")
            last = block[-1:]
    return lines + (last != b"\n")  # some source files omit the newline after the final record


def process(s3, conn, t: manifest.Task) -> str:
    existing = head(s3, RAW_BUCKET, t.object_key)
    if existing is not None and existing.get("Metadata", {}).get("sha256"):
        md = existing["Metadata"]
        manifest.finish(conn, t, "stored", bytes_=existing["ContentLength"], sha256=md["sha256"],
                        events=int(md.get("events", 0)) or None)
        return "skipped (already stored)"

    with tempfile.TemporaryDirectory(dir=os.environ.get("WORK_DIR", "/work")) as td:
        p = os.path.join(td, "f.json.gz")
        try:
            n, sha, dl_s = _download(t.url, p)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                manifest.finish(conn, t, "missing", error="HTTP 404")
                return "missing"
            raise
        events = _verify_gzip(p)
        with open(p, "rb") as f:
            s3.put_object(Bucket=RAW_BUCKET, Key=t.object_key, Body=f, ContentType="application/gzip",
                          Metadata={"sha256": sha, "events": str(events), "source-url": t.url})
        h = head(s3, RAW_BUCKET, t.object_key)
        if h is None or h["ContentLength"] != n:
            raise IOError("post-upload verification failed")
        manifest.finish(conn, t, "stored", bytes_=n, sha256=sha, events=events, download_s=dl_s)
        return f"stored {n / 1e6:.1f} MB, {events} events, {n / 1e6 / max(dl_s, 1e-3):.1f} MB/s"


def run(lease_s: int = 900) -> None:
    s3, conn = client(), manifest.connect()
    done = 0
    while (t := manifest.claim(conn, lease_s)) is not None:
        try:
            print(f"{t.hour_utc:%Y-%m-%dT%H} attempt {t.attempts}: {process(s3, conn, t)}", flush=True)
            done += 1
        except Exception as e:  # recorded; retried by any worker until MAX_ATTEMPTS
            manifest.finish(conn, t, "failed", error=f"{type(e).__name__}: {e}"[:500])
            print(f"{t.hour_utc:%Y-%m-%dT%H} attempt {t.attempts}: FAILED {e}", flush=True)
            time.sleep(min(30, 2 ** t.attempts))
    print(f"queue empty; processed {done}", flush=True)
