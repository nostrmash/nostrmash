CREATE SCHEMA graph_benchmark;
SET search_path = graph_benchmark, public;
CREATE TABLE events (id text PRIMARY KEY);
CREATE TABLE edge_baseline (
    followed_pubkey text NOT NULL,
    follower_pubkey text NOT NULL,
    source_event_id text NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    contact_list_created_at bigint NOT NULL,
    derivation_version integer NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (followed_pubkey, follower_pubkey)
);
CREATE INDEX ON edge_baseline (follower_pubkey);
CREATE INDEX ON edge_baseline (follower_pubkey, followed_pubkey);
CREATE INDEX ON edge_baseline (source_event_id);
CREATE INDEX edge_baseline_ordered ON edge_baseline (
    followed_pubkey, contact_list_created_at DESC, source_event_id DESC, follower_pubkey
);
CREATE FUNCTION bench_key(value text) RETURNS text LANGUAGE sql IMMUTABLE STRICT
AS $$ SELECT encode(sha256(convert_to(value, 'UTF8')), 'hex') $$;
CREATE UNLOGGED TABLE authors AS
SELECT n, bench_key('author-' || n) AS pubkey,
       bench_key('event-' || n) AS event_id, bench_key('updated-' || n) AS updated_id,
       CASE WHEN n % 32 = 0 THEN 4096 WHEN n % 8 = 0 THEN 384
            WHEN n % 2 = 0 THEN 192 ELSE 32 END AS degree
FROM generate_series(
    1, coalesce(nullif(current_setting('bench.author_count', true), ''), '1500')::integer
) n;
CREATE UNLOGGED TABLE targets AS
SELECT n, bench_key('target-' || n) AS pubkey FROM generate_series(1, 32768) n;
CREATE UNIQUE INDEX ON targets(n);
INSERT INTO events SELECT event_id FROM authors UNION ALL SELECT updated_id FROM authors;
INSERT INTO edge_baseline
SELECT t.pubkey, a.pubkey, a.event_id, a.n, 1
FROM authors a
CROSS JOIN LATERAL generate_series(1, a.degree) pos(n)
JOIN targets t ON t.n = CASE WHEN pos.n <= 16 THEN pos.n
    ELSE 17 + ((a.n * 1693 + pos.n * 257) % 32752) END;
