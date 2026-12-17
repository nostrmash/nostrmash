#!/usr/bin/env python3
"""Turn a verified protected-config JSON stream into an atomic import."""

import argparse
import csv
import json
import sys

KEYS = {
    "trust_seeds": {"pubkey", "is_active", "note", "created_at", "updated_at"},
    "spam_accounts": {"pubkey"},
    "confirmed_reply_patterns": {"author_pubkey", "content_sha256"},
    "curated_reads_topics": {"topic", "rank"},
    "curated_featured_authors": {"pubkey", "rank"},
    "curated_recommended_reads": {"event_id", "title", "url", "rank"},
    "curated_creator_paid_tiers": {"pubkey", "tier_id", "title", "price_sats"},
}
MAX_SIZE = 32768


def render(stream, output, *, cutover_schema_173=False):
    raw = stream.read(MAX_SIZE + 1)
    if len(raw) > MAX_SIZE:
        raise ValueError("protected config exceeds the intended export size")
    document = json.loads(raw)
    if document.get("schema") != 173 or document.get("version") != 1:
        raise ValueError("unsupported protected export format")
    state = document["tables"]
    if state.keys() != KEYS.keys():
        raise ValueError("protected config table allowlist differs")
    for name, keys in KEYS.items():
        rows = state[name]
        if not isinstance(rows, list) or len(rows) > 500 or any(
            not isinstance(row, dict) or row.keys() != keys for row in rows
        ):
            raise ValueError(f"unrecognized row shape in {name}")
    print(
        r"""\set ON_ERROR_STOP on
\set VERBOSITY terse
BEGIN;
SET LOCAL statement_timeout = '4s';
SET LOCAL lock_timeout = '150ms';
SET LOCAL search_path = pg_temp,public;""",
        file=output,
    )
    if cutover_schema_173:
        print(
            """DO $$ BEGIN
    IF current_database() <> 'postgres'
        OR (SELECT max(migration_id) FROM public.schema_migrations_audit)
            IS DISTINCT FROM 'migrations/000173_qualified_audience_publication.sql'
        OR EXISTS (SELECT FROM public.events LIMIT 1)
        OR NOT EXISTS (
            SELECT FROM public.qualified_audience_publication
            WHERE singleton AND phase = 'disabled' AND invalidated
        ) THEN
        RAISE EXCEPTION 'expected the fresh schema-173 cutover database with qualification invalidated';
    END IF;
END $$;""",
            file=output,
        )
    else:
        print(
            """DO $$ BEGIN
    IF current_database() <> 'nm_recovery_rehearsal' THEN
        RAISE EXCEPTION 'expected disposable rehearsal database';
    END IF;
END $$;""",
            file=output,
        )
    print(
        """CREATE TEMP TABLE protected_input (doc jsonb NOT NULL) ON COMMIT DROP;
COPY protected_input FROM STDIN (FORMAT CSV);""",
        file=output,
    )
    csv.writer(output, lineterminator="\n").writerow([json.dumps(state, separators=(",", ":"))])
    print(r"\.", file=output)
    for name in KEYS:
        source = f"jsonb_populate_recordset(NULL::public.{name}, (SELECT doc->'{name}' FROM protected_input))"
        print(
            f"""DO $$ BEGIN
    IF EXISTS (SELECT FROM public.{name}) THEN
        RAISE EXCEPTION 'restore requires empty protected relation';
    END IF;
    INSERT INTO public.{name} SELECT * FROM {source};
    IF EXISTS ((SELECT * FROM public.{name}) EXCEPT ALL (SELECT * FROM {source}))
        OR EXISTS ((SELECT * FROM {source}) EXCEPT ALL (SELECT * FROM public.{name})) THEN
        RAISE EXCEPTION 'restored rows differ from scoped export';
    END IF;
END $$;
SELECT '{name}', count(*) FROM public.{name};""",
            file=output,
        )
    print("COMMIT;", file=output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--approved-empty-schema-173", action="store_true",
                        help="render for the separately authorized fresh production database after its exact preflight")
    args = parser.parse_args()
    try:
        render(sys.stdin.buffer, sys.stdout, cutover_schema_173=args.approved_empty_schema_173)
    except (ValueError, KeyError, TypeError, AttributeError):
        sys.exit("Protected config rejected. Verify the approved export version and protected relations.")
