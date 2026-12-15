\set ON_ERROR_STOP on
DO $guard$
BEGIN
    IF current_database() <> 'social_graph_bench' THEN
        RAISE EXCEPTION 'Use a fresh disposable social_graph_bench database';
    END IF;
END
$guard$;
SET bench.author_count = '192';
\ir edge-fixture.sql

CREATE TABLE edge_binary (
    followed_pubkey bytea CHECK(octet_length(followed_pubkey)=32),
    follower_pubkey bytea CHECK(octet_length(follower_pubkey)=32),
    source_event_id text NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    contact_list_created_at bigint NOT NULL, derivation_version integer NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (followed_pubkey,follower_pubkey)
);
CREATE INDEX ON edge_binary(follower_pubkey);
CREATE INDEX ON edge_binary(follower_pubkey,followed_pubkey);
CREATE INDEX ON edge_binary(source_event_id);
CREATE INDEX edge_binary_ordered ON edge_binary(
    followed_pubkey,contact_list_created_at DESC,source_event_id DESC,follower_pubkey
);
INSERT INTO edge_binary
SELECT decode(followed_pubkey,'hex'),decode(follower_pubkey,'hex'),source_event_id,
       contact_list_created_at,derivation_version,updated_at FROM edge_baseline;

CREATE PROCEDURE churn(cycle_no int)
LANGUAGE SQL
AS $cycle$
    INSERT INTO events SELECT bench_key('aged-replacement-'||cycle_no||'-'||a.pubkey)
        FROM authors a WHERE a.n%8=cycle_no%8;
    WITH retired AS (
        DELETE FROM edge_baseline e USING authors a
        WHERE e.follower_pubkey=a.pubkey AND a.n%8=cycle_no%8
        RETURNING e.*
    ), numbered AS (
        SELECT r.*,row_number() OVER(PARTITION BY follower_pubkey ORDER BY followed_pubkey) AS pos FROM retired r
    )
    INSERT INTO edge_baseline
    SELECT CASE WHEN pos%100=0 THEN bench_key('swap-'||cycle_no||'-'||followed_pubkey||follower_pubkey)
                ELSE followed_pubkey END,
           follower_pubkey,bench_key('aged-replacement-'||cycle_no||'-'||follower_pubkey),
           20000+cycle_no,derivation_version,updated_at FROM numbered;
    WITH retired AS (
        DELETE FROM edge_binary e USING authors a
        WHERE e.follower_pubkey=decode(a.pubkey,'hex') AND a.n%8=cycle_no%8
        RETURNING e.*
    ), numbered AS (
        SELECT r.*,row_number() OVER(PARTITION BY follower_pubkey ORDER BY followed_pubkey) AS pos FROM retired r
    )
    INSERT INTO edge_binary
    SELECT CASE WHEN pos%100=0 THEN decode(bench_key('swap-'||cycle_no||'-'||encode(followed_pubkey,'hex')||encode(follower_pubkey,'hex')),'hex')
                ELSE followed_pubkey END,
           follower_pubkey,bench_key('aged-replacement-'||cycle_no||'-'||encode(follower_pubkey,'hex')),
           20000+cycle_no,derivation_version,updated_at FROM numbered;
$cycle$;

SELECT command FROM generate_series(1,12) AS cycle_no
CROSS JOIN LATERAL (VALUES (1,format('CALL churn(%s)',cycle_no)),(2,'VACUUM edge_baseline, edge_binary')) parts(ord,command)
ORDER BY cycle_no,ord
\gexec

SELECT count(*) AS edges,pg_total_relation_size('edge_baseline') AS aged_wide_bytes,
       pg_total_relation_size('edge_binary') AS aged_binary_bytes,
       pg_relation_size('edge_baseline_ordered') AS aged_wide_cursor_bytes,
       pg_relation_size('edge_binary_ordered') AS aged_binary_cursor_bytes FROM edge_baseline;

CREATE TEMP VIEW binary_text AS
SELECT encode(followed_pubkey,'hex') AS followed_pubkey,encode(follower_pubkey,'hex') AS follower_pubkey,
       source_event_id,contact_list_created_at,derivation_version,updated_at FROM edge_binary;
DO $parity$
BEGIN
    IF EXISTS (TABLE edge_baseline EXCEPT TABLE binary_text)
       OR EXISTS (TABLE binary_text EXCEPT TABLE edge_baseline) THEN
        RAISE EXCEPTION 'binary layout changed current relationships or provenance';
    END IF;
END
$parity$;

-- Many authors share this target. Earlier batches deliberately use equal
-- contact-list timestamps. Compare ordered pages across the timestamp tie.
CREATE TEMP VIEW wide_page AS
SELECT array_agg(follower_pubkey ORDER BY contact_list_created_at DESC,source_event_id DESC,follower_pubkey) AS keys
FROM (
    SELECT follower_pubkey,contact_list_created_at,source_event_id FROM edge_baseline
    WHERE followed_pubkey=(SELECT pubkey FROM targets WHERE n=1)
    ORDER BY contact_list_created_at DESC,source_event_id DESC,follower_pubkey OFFSET 23 LIMIT 80
) w;
CREATE TEMP VIEW binary_page AS
SELECT array_agg(encode(follower_pubkey,'hex') ORDER BY contact_list_created_at DESC,source_event_id DESC,follower_pubkey) AS keys
FROM (
    SELECT follower_pubkey,contact_list_created_at,source_event_id FROM edge_binary
    WHERE followed_pubkey=(SELECT decode(pubkey,'hex') FROM targets WHERE n=1)
    ORDER BY contact_list_created_at DESC,source_event_id DESC,follower_pubkey OFFSET 23 LIMIT 80
) b;
DO $cursor$
BEGIN
    IF EXISTS (TABLE wide_page EXCEPT TABLE binary_page) THEN
        RAISE EXCEPTION 'binary layout changed cursor page ordering';
    END IF;
END
$cursor$;
