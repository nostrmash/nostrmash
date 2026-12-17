#!/usr/bin/env python3
"""Pair exact SQL shapes on a small, isolated PostgreSQL 18 CI fixture."""

import json
import os
from pathlib import Path
import re
import statistics
import subprocess


BASE = "cfd1bd8041a9e5f9f0057b6d74d5411211ea567c"
EXPLAIN = "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) "


def source(path, old):
    if old:
        return subprocess.check_output(["git", "show", f"{BASE}:{path}"], text=True, timeout=5)
    return Path(path).read_text()


def statement(text, marker):
    start = text.index(marker)
    return text[start:text.index(chr(96), start)].strip()


def table_sql(path, marker):
    return Path(path).read_text().split(marker, 1)[1].split(";", 1)[0].join((marker, ";"))


def execute(sql):
    result = subprocess.run(["psql", "-XAtq", "-v", "ON_ERROR_STOP=1",
                             os.environ["TEST_DATABASE_URL"]], input=sql, text=True,
                            check=True, stdout=subprocess.PIPE, timeout=20)
    decoder = json.JSONDecoder()
    remaining = result.stdout.lstrip()
    while remaining:
        value, end = decoder.raw_decode(remaining)
        yield value[0]
        remaining = remaining[end:].lstrip()


def case_sql(old, pair):
    seed = pair * 12000
    author_source = source("internal/derivation/projection_ecosystem.go", old)
    author = statement(author_source, "INSERT INTO author_first_seen")
    author = re.sub(r"VALUES \(\$1, to_timestamp\(\$2::double precision\), \$3\)",
                    f"SELECT md5(i::text), to_timestamp(200), md5((i+1)::text) "
                    f"FROM generate_series({seed+1},{seed+1000}) g(i)", author)
    claim = statement(source("internal/derivation/projection_incremental_stats.go", old),
                      "INSERT INTO applied_stat_deltas (event_id, projection)")
    claim = claim.replace("VALUES ($1, $2)", f"SELECT lpad(i::text,64,'0'), 'tag_enrichment' "
                          f"FROM generate_series({seed+1},{seed+2000}) g(i)"
                          + ("" if old else " WHERE i % 2000 BETWEEN 1 AND 135"))
    meili = source("internal/meili/sync_load.go", old)
    columns = re.search(r"const searchDocumentColumns = `([^\x60]+)`", meili)[1]
    search = meili.split("func loadSearchDocumentsForBatch", 1)[1].split("pool.Query(ctx, `", 1)[1]
    search = search.split(", noteIDs, profilePubkeys)", 1)[0].strip().rstrip(chr(96))
    search = search.replace("`+searchDocumentColumns+`", columns)
    search = search.replace("$1", "ARRAY(SELECT 'n'||i FROM generate_series(1,22) g(i))")
    search = search.replace("$2", "ARRAY(SELECT 'p'||i FROM generate_series(1,600) g(i))")
    trust = statement(source("internal/store/trust/trusted_discovery_projection_tx.go", old),
                      "INSERT INTO trusted_note_discovery_candidates")
    trust = trust.replace("$1", "now()").replace("$2", "1").replace("$3", str(31 * 86400))
    return [claim, author, search, trust, trust]


def measure(old, pair):
    # These are disposable stand-ins for the exact target tables, indexes,
    # cardinalities and age mix. Integration tests exercise all real readers,
    # writers and dependent schema. No physical savings extrapolation.
    seed = pair * 12000
    fixtures = [
        table_sql("migrations/000063_incremental_author_stats.sql", "CREATE TABLE IF NOT EXISTS applied_stat_deltas"),
        table_sql("migrations/000063_incremental_author_stats.sql", "CREATE INDEX IF NOT EXISTS idx_applied_stat_deltas_applied_at"),
        table_sql("migrations/000117_ecosystem_stats.sql", "CREATE TABLE IF NOT EXISTS author_first_seen"),
        table_sql("migrations/000117_ecosystem_stats.sql", "CREATE INDEX IF NOT EXISTS idx_author_first_seen_at"),
        table_sql("migrations/000036_search_documents.sql", "CREATE TABLE IF NOT EXISTS search_documents"),
    ]
    sql = "BEGIN; SET LOCAL statement_timeout = '4s'; CREATE SCHEMA nm_v2_probe; SET LOCAL search_path=nm_v2_probe;\n"
    sql += "\n".join(fixtures)
    sql += f"""
    INSERT INTO author_first_seen
      SELECT md5(i::text), to_timestamp(100), md5(i::text) FROM generate_series({seed+1},{seed+1000}) g(i);
    INSERT INTO search_documents(entity_type,entity_id,body) SELECT 'note','n'||i,repeat(md5(i::text),8) FROM generate_series(1,12000) g(i);
    INSERT INTO search_documents(entity_type,entity_id,body) SELECT 'profile','p'||i,repeat(md5(i::text),8) FROM generate_series(1,12000) g(i);
    INSERT INTO search_documents(entity_type,entity_id,identity_tokens)
      SELECT 'identity','i'||i,ARRAY['p'||i] FROM generate_series(1,12000,10) g(i);
    CREATE INDEX ON search_documents USING gin(identity_tokens) WHERE entity_type='identity';
    CREATE TABLE event_hashtags(event_id text, hashtag text, PRIMARY KEY(event_id,hashtag));
    INSERT INTO event_hashtags SELECT 'n'||i,'t'||(i%8) FROM generate_series(1,12000,5) g(i);
    INSERT INTO search_documents(entity_type,entity_id,popularity) SELECT 'hashtag','t'||i,10 FROM generate_series(0,7) g(i);
    CREATE TABLE note_discovery_stats(event_id text PRIMARY KEY, author_pubkey text, created_at bigint);
    CREATE TABLE trusted_note_discovery_candidates(event_id text PRIMARY KEY, author_pubkey text,
       min_hops integer, trust_score double precision, source_run_id bigint,
       trust_snapshot_refreshed_at timestamptz, derivation_version integer, projected_at timestamptz);
    CREATE TABLE trust_pubkeys_latest(pubkey text PRIMARY KEY, min_hops integer, score double precision, source_run_id bigint);
    INSERT INTO note_discovery_stats
      SELECT md5(i::text), md5((i%300)::text), extract(epoch FROM now())::bigint - (i%120)*86400
      FROM generate_series({seed+1},{seed+12000}) g(i);
    INSERT INTO trust_pubkeys_latest SELECT md5(i::text),1,0.5,1 FROM generate_series(0,299) g(i);
    ANALYZE search_documents;
    ANALYZE note_discovery_stats;
    ANALYZE trust_pubkeys_latest;
    """
    cases = case_sql(old, pair)
    sql += "".join(EXPLAIN + case + ";\n" for case in cases[:4])
    # Model the hourly sweep's removal of 2k stale candidates before refresh.
    sql += """DELETE FROM trusted_note_discovery_candidates
              WHERE event_id IN (SELECT event_id FROM trusted_note_discovery_candidates ORDER BY event_id LIMIT 2000);
              UPDATE trust_pubkeys_latest SET score=0.6 WHERE pubkey < '2';
           """
    sql += EXPLAIN + cases[4] + "; ROLLBACK;"
    result = []
    for data in execute(sql):
        plan = data["Plan"]
        result.append((plan.get("WAL Bytes", 0), plan.get("Shared Hit Blocks", 0) +
                       plan.get("Shared Read Blocks", 0), data["Execution Time"]))
    if len(result) != len(cases):
        raise ValueError(f"expected all {len(cases)} measurements, got {len(result)}")
    return result


def main():
    if os.environ.get("GITHUB_ACTIONS") != "true" or not os.environ["TEST_DATABASE_URL"].startswith(
            "postgres://nostrmash:nostrmash@localhost:5432/nostrmash?"):
        raise SystemExit("use the isolated hosted CI database")
    names = ("enrichment claims", "author first seen", "incremental search reads",
             "aged discovery refresh", "post-sweep discovery refresh")
    samples = [[], []]
    for pair in range(5):
        for old in (bool(pair % 2), not bool(pair % 2)):
            samples[old].append(measure(old, pair))
    for index, name in enumerate(names):
        print(name)
        for label, runs in zip(("baseline", "candidate"), samples[::-1]):
            print(f"  {label} median WAL B, buffer accesses, execution ms:",
                  [round(statistics.median(row[index][m] for row in runs), 3) for m in range(3)])
        print("  pairs baseline/candidate:", [list(zip(old[index], new[index]))
                                               for old, new in zip(samples[1], samples[0])])


if __name__ == "__main__":
    main()
