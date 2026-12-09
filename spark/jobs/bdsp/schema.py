"""Explicit read schema for GH Archive events (envelope + union of the payload fields used downstream).

Only listed fields are materialised; everything else in the JSON (URLs, avatars, commit-author e-mails,
full repository descriptors, ...) is skipped by the parser, which bounds memory and removes PII early.
"""
from pyspark.sql.types import (ArrayType, BooleanType, LongType, StringType, StructField, StructType)


def S(*fields):
    return StructType(list(fields))


def f(name, t=StringType()):
    return StructField(name, t, True)


L, B = LongType(), BooleanType()
USER = S(f("id", L), f("login"))
LABELS = ArrayType(S(f("name")))

PULL_REQUEST = S(
    f("id", L), f("number", L), f("state"), f("title"), f("body"), f("draft", B), f("merged", B),
    f("created_at"), f("closed_at"), f("merged_at"), f("user", USER), f("merged_by", USER),
    f("author_association"), f("additions", L), f("deletions", L), f("changed_files", L),
    f("commits", L), f("comments", L), f("review_comments", L), f("labels", LABELS),
    f("base", S(f("ref"), f("repo", S(f("id", L))))), f("head", S(f("ref"), f("repo", S(f("id", L))))),
)
ISSUE = S(
    f("id", L), f("number", L), f("state"), f("state_reason"), f("title"), f("body"),
    f("created_at"), f("closed_at"), f("user", USER), f("author_association"), f("comments", L),
    f("labels", LABELS), f("pull_request", S(f("url"))),
)
COMMENT = S(
    f("id", L), f("body"), f("user", USER), f("author_association"), f("created_at"),
    f("pull_request_review_id", L), f("path"),
)
REVIEW = S(f("id", L), f("state"), f("body"), f("user", USER), f("author_association"), f("submitted_at"))
FORKEE = S(f("id", L), f("full_name"), f("language"), f("stargazers_count", L))
RELEASE = S(f("id", L), f("tag_name"), f("prerelease", B), f("published_at"), f("assets", ArrayType(S(f("id", L)))))

PAYLOAD = S(
    f("action"), f("ref"), f("ref_type"), f("master_branch"), f("description"), f("pusher_type"),
    f("push_id", L), f("size", L), f("distinct_size", L), f("head"), f("before"),
    f("number", L), f("pull_request", PULL_REQUEST), f("issue", ISSUE), f("comment", COMMENT),
    f("review", REVIEW), f("forkee", FORKEE), f("release", RELEASE), f("member", USER),
    f("pages", ArrayType(S(f("action")))),
)

EVENT = S(
    f("id"), f("type"), f("created_at"), f("public", B),
    f("actor", USER), f("repo", S(f("id", L), f("name"))), f("org", USER),
    f("payload", PAYLOAD),
    f("_corrupt_record"),
)
