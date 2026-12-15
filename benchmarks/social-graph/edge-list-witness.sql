\set ON_ERROR_STOP on
-- Reuse the binary/text control and their aged, skewed relationship state.
\ir edge-binary-aged.sql

CREATE TABLE signed_list_reference (
    witness_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_event_id text NOT NULL UNIQUE REFERENCES events(id) ON DELETE CASCADE,
    follower_pubkey bytea NOT NULL CHECK(octet_length(follower_pubkey)=32),
    contact_list_created_at bigint NOT NULL,
    UNIQUE (witness_id, follower_pubkey, contact_list_created_at)
);
CREATE TABLE edge_list_reference (
    followed_pubkey bytea NOT NULL CHECK(octet_length(followed_pubkey)=32),
    follower_pubkey bytea NOT NULL CHECK(octet_length(follower_pubkey)=32),
    witness_id bigint NOT NULL,
    contact_list_created_at bigint NOT NULL,
    derivation_version integer NOT NULL,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (followed_pubkey,follower_pubkey),
    FOREIGN KEY (witness_id,follower_pubkey,contact_list_created_at)
        REFERENCES signed_list_reference(witness_id,follower_pubkey,contact_list_created_at) ON DELETE CASCADE
);
CREATE INDEX ON edge_list_reference (follower_pubkey);
CREATE INDEX ON edge_list_reference (follower_pubkey,followed_pubkey);
CREATE INDEX ON edge_list_reference (witness_id);
-- Keep the timestamp for incoming reads. The exact signed event ID remains
-- the second sort key in the query, so ties require a join and a sort.
CREATE INDEX edge_list_reference_ordered ON edge_list_reference(followed_pubkey,contact_list_created_at DESC,follower_pubkey);

INSERT INTO signed_list_reference(source_event_id,follower_pubkey,contact_list_created_at)
SELECT DISTINCT source_event_id,follower_pubkey,contact_list_created_at FROM edge_binary;
INSERT INTO edge_list_reference
SELECT b.followed_pubkey,b.follower_pubkey,w.witness_id,b.contact_list_created_at,b.derivation_version,b.updated_at
FROM edge_binary b JOIN signed_list_reference w USING (source_event_id);

CREATE PROCEDURE churn_list_references(cycle_no int)
LANGUAGE SQL
AS $cycle$
    CALL churn(cycle_no);
    DELETE FROM edge_list_reference e USING authors a
    WHERE e.follower_pubkey=decode(a.pubkey,'hex') AND a.n%8=cycle_no%8;
    INSERT INTO signed_list_reference(source_event_id,follower_pubkey,contact_list_created_at)
    SELECT DISTINCT b.source_event_id,b.follower_pubkey,b.contact_list_created_at FROM edge_binary b
    JOIN authors a ON b.follower_pubkey=decode(a.pubkey,'hex') AND a.n%8=cycle_no%8
    ON CONFLICT (source_event_id) DO NOTHING;
    INSERT INTO edge_list_reference
    SELECT b.followed_pubkey,b.follower_pubkey,w.witness_id,b.contact_list_created_at,b.derivation_version,b.updated_at
    FROM edge_binary b JOIN signed_list_reference w USING (source_event_id)
    JOIN authors a ON b.follower_pubkey=decode(a.pubkey,'hex') AND a.n%8=cycle_no%8;
$cycle$;

SELECT command FROM generate_series(13,24) cycle_no
CROSS JOIN LATERAL (VALUES (1,format('CALL churn_list_references(%s)',cycle_no)),
    (2,'VACUUM ANALYZE edge_baseline, edge_binary, edge_list_reference, signed_list_reference')) parts(ord,command)
ORDER BY cycle_no,ord
\gexec

CREATE TEMP VIEW normalized_edges AS
SELECT e.followed_pubkey,e.follower_pubkey,w.source_event_id,e.contact_list_created_at,e.derivation_version,e.updated_at
FROM edge_list_reference e JOIN signed_list_reference w USING (witness_id);
CREATE TEMP VIEW referrals_after AS
SELECT contact_list_created_at,source_event_id,follower_pubkey
FROM edge_binary
WHERE followed_pubkey=(SELECT decode(pubkey,'hex') FROM targets WHERE n=1)
ORDER BY contact_list_created_at DESC,source_event_id DESC,follower_pubkey
OFFSET 110 LIMIT 1;

CREATE TEMP VIEW binary_seek AS
SELECT b.follower_pubkey,b.source_event_id,b.contact_list_created_at
FROM edge_binary b
WHERE b.followed_pubkey=(SELECT decode(pubkey,'hex') FROM targets WHERE n=1)
  AND EXISTS (
      SELECT 1 FROM referrals_after a
      WHERE b.contact_list_created_at < a.contact_list_created_at
         OR (b.contact_list_created_at = a.contact_list_created_at AND
             (b.source_event_id < a.source_event_id
              OR (b.source_event_id = a.source_event_id AND b.follower_pubkey > a.follower_pubkey)))
  )
ORDER BY b.contact_list_created_at DESC,b.source_event_id DESC,b.follower_pubkey LIMIT 50;

CREATE TEMP VIEW normalized_seek AS
SELECT b.follower_pubkey,b.source_event_id,b.contact_list_created_at
FROM normalized_edges b
WHERE b.followed_pubkey=(SELECT decode(pubkey,'hex') FROM targets WHERE n=1)
  AND EXISTS (
      SELECT 1 FROM referrals_after a
      WHERE b.contact_list_created_at < a.contact_list_created_at
         OR (b.contact_list_created_at = a.contact_list_created_at AND
             (b.source_event_id < a.source_event_id
              OR (b.source_event_id = a.source_event_id AND b.follower_pubkey > a.follower_pubkey)))
  )
ORDER BY b.contact_list_created_at DESC,b.source_event_id DESC,b.follower_pubkey LIMIT 50;

DO $parity$
BEGIN
    IF EXISTS ((TABLE normalized_edges EXCEPT TABLE edge_binary) UNION ALL (TABLE edge_binary EXCEPT TABLE normalized_edges))
        OR (SELECT array_agg(follower_pubkey ORDER BY contact_list_created_at DESC,source_event_id DESC,follower_pubkey) FROM binary_seek)
        IS DISTINCT FROM
        (SELECT array_agg(follower_pubkey ORDER BY contact_list_created_at DESC,source_event_id DESC,follower_pubkey) FROM normalized_seek)
    THEN
        RAISE EXCEPTION 'normalization changed current evidence or the deep tied cursor';
    END IF;
END
$parity$;

SELECT pg_total_relation_size('edge_binary') AS binary_bytes,
       pg_total_relation_size('edge_list_reference') AS by_list_edges_bytes,
       pg_total_relation_size('signed_list_reference') AS list_dictionary_bytes,
       count(*) AS stored_current_and_prior_lists
FROM signed_list_reference;

SELECT format('EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) SELECT * FROM %I',name)
FROM generate_series(1,3) cycle CROSS JOIN (VALUES ('binary_seek',0),('normalized_seek',1)) v(name,i)
ORDER BY cycle,(i+cycle)%2
\gexec

DO $cascade$
DECLARE victim text;
BEGIN
    SELECT source_event_id INTO victim FROM edge_binary ORDER BY source_event_id LIMIT 1;
    DELETE FROM events WHERE id=victim;
    IF EXISTS (SELECT 1 FROM signed_list_reference WHERE source_event_id=victim)
       OR EXISTS ((TABLE normalized_edges EXCEPT TABLE edge_binary) UNION ALL (TABLE edge_binary EXCEPT TABLE normalized_edges))
    THEN
        RAISE EXCEPTION 'normalization changed witness cascade';
    END IF;
END
$cascade$;
