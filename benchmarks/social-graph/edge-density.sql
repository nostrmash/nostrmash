\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'social_graph_bench' THEN
        RAISE EXCEPTION 'Use a fresh disposable social_graph_bench database';
    END IF;
END
$guard$;
\ir edge-fixture.sql

VACUUM (ANALYZE) edge_baseline;

-- Start from a freshly built index, then age and compare both index copies
-- on the same live rows, visibility map and key definition.
REINDEX INDEX edge_baseline_ordered;
SELECT pg_relation_size('edge_baseline_ordered') AS initial_fresh_bytes;

CREATE PROCEDURE age_edge_index(cycle integer)
LANGUAGE plpgsql AS $$
DECLARE
    author record;
    replacement_id text;
BEGIN
    FOR author IN SELECT * FROM authors WHERE n % 32 = cycle % 32 OR n % 13 = cycle % 13
                  ORDER BY pubkey LOOP
        replacement_id := bench_key('density-' || cycle || '-' || author.pubkey);
        INSERT INTO events VALUES (replacement_id);
        WITH removed AS (
            DELETE FROM edge_baseline WHERE follower_pubkey = author.pubkey
            RETURNING followed_pubkey, follower_pubkey, derivation_version
        )
        INSERT INTO edge_baseline (
            followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at, derivation_version
        )
        SELECT followed_pubkey, follower_pubkey, replacement_id, 1500 * cycle + author.n, derivation_version
        FROM removed;
    END LOOP;
END $$;

CHECKPOINT;
SELECT pg_current_wal_insert_lsn() AS age_start \gset
CALL age_edge_index(1);
VACUUM (ANALYZE) edge_baseline;
CALL age_edge_index(2);
VACUUM (ANALYZE) edge_baseline;
CALL age_edge_index(3);
VACUUM (ANALYZE) edge_baseline;
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'age_start') AS age_wal_bytes,
       pg_relation_size('edge_baseline_ordered') AS aged_ordered_bytes,
       pg_indexes_size('edge_baseline') AS aged_all_index_bytes,
       count(*) AS live_pairs
FROM edge_baseline;

SELECT pg_current_wal_insert_lsn() AS build_start \gset
\timing on
CREATE INDEX edge_baseline_fresh ON edge_baseline (
    followed_pubkey, contact_list_created_at DESC, source_event_id DESC, follower_pubkey
);
\timing off
SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'build_start') AS build_wal_bytes,
       pg_relation_size('edge_baseline_fresh') AS fresh_ordered_bytes,
       pg_relation_size('edge_baseline_ordered') - pg_relation_size('edge_baseline_fresh') AS same_definition_gap_bytes;

-- Both indexes face exactly the same fourth cycle. Compare steady maintenance
-- in independent single-index clones before making a release decision.
CALL age_edge_index(4);
VACUUM (ANALYZE) edge_baseline;
SELECT pg_relation_size('edge_baseline_ordered') AS aged_after_fourth_bytes,
       pg_relation_size('edge_baseline_fresh') AS fresh_after_fourth_bytes,
       count(*) AS live_pairs
FROM edge_baseline;

-- Age the original definition alone for another five cycles. The second
-- fresh build is a reference again, avoiding concurrent index maintenance.
DROP INDEX edge_baseline_fresh;
CALL age_edge_index(5);
VACUUM (ANALYZE) edge_baseline;
CALL age_edge_index(6);
VACUUM (ANALYZE) edge_baseline;
CALL age_edge_index(7);
VACUUM (ANALYZE) edge_baseline;
CALL age_edge_index(8);
VACUUM (ANALYZE) edge_baseline;
CALL age_edge_index(9);
VACUUM (ANALYZE) edge_baseline;

CREATE INDEX edge_baseline_fresh ON edge_baseline (
    followed_pubkey, contact_list_created_at DESC, source_event_id DESC, follower_pubkey
);
SELECT pg_relation_size('edge_baseline_ordered') AS aged_after_ninth_bytes,
       pg_relation_size('edge_baseline_fresh') AS ninth_fresh_reference_bytes,
       count(*) AS live_pairs
FROM edge_baseline;
