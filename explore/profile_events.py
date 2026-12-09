"""W1: profile a local sample of GH Archive hourly files (exploration only).

Collects: event-type counts, top-level and payload field-path presence per type,
JSON types per path, nesting depth, record size, duplicates, timestamp/file-hour
consistency, bot share, activity concentration.

Usage: python explore/profile_events.py --in ~/data/w1_sample --out explore/output/profile_2025-07-16.json
"""
from __future__ import annotations

import argparse
import gzip
import json
import re
from collections import Counter, defaultdict
from multiprocessing import Pool
from pathlib import Path

FILE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json\.gz$")
MAX_DEPTH_PATHS = 3  # path depth recorded in presence statistics


def jtype(v):
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "bool"
    if isinstance(v, int):
        return "int"
    if isinstance(v, float):
        return "float"
    if isinstance(v, str):
        return "string"
    if isinstance(v, list):
        return "array"
    return "object"


def walk(v, prefix, depth, paths, types):
    """Record field paths up to MAX_DEPTH_PATHS; return max nesting depth."""
    if isinstance(v, dict):
        md = depth
        for k, x in v.items():
            p = f"{prefix}.{k}" if prefix else k
            if depth < MAX_DEPTH_PATHS:
                paths.add(p)
                types[p][jtype(x)] += 1
            md = max(md, walk(x, p, depth + 1, paths, types))
        return md
    if isinstance(v, list):
        md = depth
        for x in v[:5]:
            md = max(md, walk(x, prefix + "[]", depth + 1, paths, types))
        return md
    return depth


def profile_file(path: str):
    m = FILE_RE.search(path)
    file_hour = int(m.group(2))
    r = {
        "n": 0, "bytes": 0, "bad_json": 0, "ts_hour_mismatch": 0,
        "type": Counter(), "top_presence": Counter(), "depth": Counter(),
        "size_hist": Counter(), "bot_events": 0,
        "payload_presence": defaultdict(Counter), "payload_types": defaultdict(lambda: defaultdict(Counter)),
        "action": defaultdict(Counter), "repo": Counter(), "actor": Counter(),
        "bots": set(), "ids": [], "null_top": Counter(), "hour": Counter(),
    }
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            r["n"] += 1
            r["bytes"] += len(line)
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                r["bad_json"] += 1
                continue
            t = e.get("type")
            r["type"][t] += 1
            for k, v in e.items():
                r["top_presence"][k] += 1
                if v is None:
                    r["null_top"][k] += 1
            ca = e.get("created_at") or ""
            r["hour"][ca[11:13]] += 1
            if not ca or int(ca[11:13]) != file_hour:
                r["ts_hour_mismatch"] += 1
            r["size_hist"][min(len(line) // 1024, 64)] += 1
            paths, types = set(), r["payload_types"][t]
            d = walk(e.get("payload") or {}, "", 0, paths, types)
            r["depth"][d] += 1
            for p in paths:
                r["payload_presence"][t][p] += 1
            act = (e.get("payload") or {}).get("action")
            if act is not None:
                r["action"][t][act] += 1
            login = (e.get("actor") or {}).get("login", "")
            if login.endswith("[bot]"):
                r["bot_events"] += 1
                r["bots"].add(login)
            r["repo"][(e.get("repo") or {}).get("id")] += 1
            r["actor"][(e.get("actor") or {}).get("id")] += 1
            r["ids"].append(e.get("id"))
    # make picklable
    r["payload_presence"] = dict(r["payload_presence"])
    r["payload_types"] = {t: {p: dict(c) for p, c in d.items()} for t, d in r["payload_types"].items()}
    r["action"] = dict(r["action"])
    return r


def share_top(counter: Counter, frac: float) -> float:
    vals = sorted(counter.values(), reverse=True)
    k = max(1, int(len(vals) * frac))
    return sum(vals[:k]) / max(1, sum(vals))


def gini(counter: Counter) -> float:
    v = sorted(counter.values())
    n, s = len(v), sum(v)
    if n == 0 or s == 0:
        return 0.0
    cum = sum((i + 1) * x for i, x in enumerate(v))
    return (2 * cum) / (n * s) - (n + 1) / n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--in", dest="inp", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--procs", type=int, default=12)
    a = ap.parse_args()
    files = sorted(str(p) for p in Path(a.inp).expanduser().glob("*.json.gz"))
    with Pool(a.procs) as pool:
        parts = pool.map(profile_file, files)

    tot = {k: 0 for k in ("n", "bytes", "bad_json", "ts_hour_mismatch", "bot_events")}
    type_c, top_c, null_c, depth_c, size_c = Counter(), Counter(), Counter(), Counter(), Counter()
    pres, ptypes, act = defaultdict(Counter), defaultdict(lambda: defaultdict(Counter)), defaultdict(Counter)
    repo_c, actor_c, bots, ids, per_file = Counter(), Counter(), set(), Counter(), {}
    for f, r in zip(files, parts):
        per_file[Path(f).name] = r["n"]
        for k in tot:
            tot[k] += r[k]
        type_c.update(r["type"]); top_c.update(r["top_presence"]); null_c.update(r["null_top"])
        depth_c.update(r["depth"]); size_c.update(r["size_hist"])
        for t, c in r["payload_presence"].items():
            pres[t].update(c)
        for t, d in r["payload_types"].items():
            for p, c in d.items():
                ptypes[t][p].update(c)
        for t, c in r["action"].items():
            act[t].update(c)
        repo_c.update(r["repo"]); actor_c.update(r["actor"]); bots |= r["bots"]
        ids.update(r["ids"])

    dup_ids = sum(c - 1 for c in ids.values() if c > 1)
    n = tot["n"]
    out = {
        "files": len(files), "events": n, "uncompressed_bytes": tot["bytes"],
        "bad_json": tot["bad_json"], "duplicate_ids": dup_ids,
        "created_at_outside_file_hour": tot["ts_hour_mismatch"],
        "events_per_file": per_file,
        "event_types": dict(type_c.most_common()),
        "top_level_presence": {k: round(v / n, 6) for k, v in top_c.most_common()},
        "top_level_null": dict(null_c),
        "payload_max_depth_hist": dict(sorted(depth_c.items())),
        "record_size_kb_hist": dict(sorted(size_c.items())),
        "distinct_repos": len(repo_c), "distinct_actors": len(actor_c),
        "bot_accounts": len(bots), "bot_event_share": round(tot["bot_events"] / n, 4),
        "repo_concentration": {
            "top1pct_share": round(share_top(repo_c, 0.01), 4),
            "top10_repos_events": repo_c.most_common(10), "gini": round(gini(repo_c), 4)},
        "actor_concentration": {
            "top1pct_share": round(share_top(actor_c, 0.01), 4),
            "top10_actors_events": actor_c.most_common(10), "gini": round(gini(actor_c), 4)},
        "actions": {t: dict(c) for t, c in act.items()},
        "payload_paths": {
            t: {p: {"presence": round(c / type_c[t], 4), "types": dict(ptypes[t][p])}
                for p, c in sorted(pres[t].items())}
            for t in type_c},
    }
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(out, indent=1, default=str), encoding="utf-8")
    print(json.dumps({k: out[k] for k in (
        "files", "events", "uncompressed_bytes", "bad_json", "duplicate_ids",
        "created_at_outside_file_hour", "event_types", "distinct_repos", "distinct_actors",
        "bot_accounts", "bot_event_share", "repo_concentration", "actor_concentration",
        "payload_max_depth_hist", "top_level_presence")}, indent=1, default=str))


if __name__ == "__main__":
    main()
