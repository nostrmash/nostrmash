#!/usr/bin/env python3
"""Compare reviewed and published moderation evidence with read-only authority."""

import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time


LIMIT = 4096
HEX_KEY = re.compile(r"[a-f0-9]{64}")


def checked_set(values, width):
    if len(values) > LIMIT:
        raise ValueError("evidence inventory exceeds its read bound")
    result = set()
    for row in values:
        if len(row) != width or any(not isinstance(value, str) or not HEX_KEY.fullmatch(value) for value in row):
            raise ValueError("invalid evidence identity")
        result.add(tuple(row))
    return result


def review_snapshot(path):
    with sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1) as db:
        deadline = time.monotonic() + 1
        db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        replies = db.execute("SELECT author, fingerprint FROM candidates WHERE decision='confirmed' "
                             "ORDER BY author, fingerprint LIMIT ?", (LIMIT + 1,)).fetchall()
        accounts = db.execute("SELECT author FROM account_reviews WHERE active=1 ORDER BY author LIMIT ?",
                              (LIMIT + 1,)).fetchall()
    db.close()
    return checked_set(replies, 2), checked_set(accounts, 1)


def publication_snapshot(container):
    if not re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", container):
        raise ValueError("invalid PostgreSQL container identity")
    sql = f"""
        BEGIN READ ONLY;
        SET LOCAL statement_timeout = '2s';
        SET LOCAL lock_timeout = '150ms';
        SET LOCAL temp_file_limit = 0;
        SET LOCAL ROLE nostrmash_runtime;
        SELECT json_build_array(
          (SELECT coalesce(json_agg(json_build_array(author_pubkey, content_sha256)), '[]')
           FROM (SELECT author_pubkey, content_sha256 FROM public.confirmed_reply_patterns
                 ORDER BY author_pubkey, content_sha256 LIMIT {LIMIT + 1}) AS replies),
          (SELECT coalesce(json_agg(json_build_array(pubkey)), '[]')
           FROM (SELECT pubkey FROM public.spam_accounts ORDER BY pubkey LIMIT {LIMIT + 1}) AS accounts));
        ROLLBACK;
    """
    command = ["docker", "exec", "-i", container, "sh", "-ec",
               'exec psql -qXAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"']
    result = subprocess.run(command, input=sql, text=True, capture_output=True, timeout=5, check=True)
    replies, accounts = json.loads(result.stdout)
    return checked_set(replies, 2), checked_set(accounts, 1)


def compare(desired, published):
    return {family: {"reviewed": len(reviewed), "published": len(stored),
                     "unpublished": len(reviewed - stored), "no_longer_reviewed": len(stored - reviewed)}
            for family, reviewed, stored in zip(("reply_patterns", "account_reviews"), desired, published)}


def main():
    try:
        path = Path(os.environ.get("STATE_DIRECTORY", "/var/lib/nostrmash-storage")) / "review.sqlite"
        desired = review_snapshot(path)
        published = publication_snapshot(os.environ["NOSTRMASH_POSTGRES_CONTAINER"])
        print(json.dumps(compare(desired, published), sort_keys=True))
    except (OSError, KeyError, TypeError, ValueError, sqlite3.Error, subprocess.SubprocessError):
        sys.exit("Read-only moderation evidence comparison unavailable.")


if __name__ == "__main__":
    main()
