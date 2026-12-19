package main

const proofDeadlines = `
	SET LOCAL statement_timeout = '5s';
	SET LOCAL lock_timeout = '75ms';
	SET LOCAL transaction_timeout = '3min';
`

const certificateVersionSQL = `
	SELECT ROW(c.ctid,c.xmin)::text
	FROM observed_follower_certificates c
	WHERE c.pubkey=$1 AND c.follower_count IS NULL
`

const candidateCountSQL = `
	SELECT count(*) FROM (
		SELECT 1 FROM follower_edges WHERE followed_pubkey=$1
		ORDER BY follower_pubkey LIMIT $2
	) bounded
`

const incomingColumns = `follower_pubkey, source_event_id, contact_list_created_at,
	ROW(ctid,xmin)::text AS edge_version,
	follower_pubkey <> $1 AND follower_pubkey COLLATE "C" ~ '^[0-9a-f]{64}$' AS eligible`

// Both phases compare the same indexed provenance. The first phase verifies
// membership in the projected JSON. The final phase verifies tuple identity
// without opening the JSON payload a second time.
const sourceLookup = `
	FROM contact_lists_latest c
	JOIN replaceable_state r ON r.pubkey=c.pubkey AND r.kind=3 AND r.d_tag=''
		AND r.event_id=c.event_id AND r.created_at=c.created_at
	JOIN events e ON e.id=c.event_id AND e.pubkey=c.pubkey
		AND e.kind=3 AND e.created_at=c.created_at
	WHERE i.eligible AND c.pubkey=i.follower_pubkey
		AND c.event_id=i.source_event_id AND c.created_at=i.contact_list_created_at
	LIMIT 1
`

const sourceVersion = `jsonb_build_array(c.ctid::text,c.xmin::text,r.ctid::text,r.xmin::text,
	e.tableoid::text,e.ctid::text,e.xmin::text)::text AS version`

// Preparation already verified the coordinate, source event and target in
// these exact tuples. The pinned snapshot prevents tuple slot reuse. The
// comparison checks visibility and xmin at those heap positions in its own
// snapshot, including the canonical event's relation identity.
const compareSourceLookup = `
	SELECT true AS present
	FROM contact_lists_latest c
	JOIN replaceable_state r ON r.ctid=(p.source_version->>2)::tid
		AND r.xmin=(p.source_version->>3)::xid
	JOIN events e ON e.ctid=(p.source_version->>5)::tid
		AND e.xmin=(p.source_version->>6)::xid AND e.tableoid=(p.source_version->>4)::oid
	WHERE i.eligible AND c.ctid=(p.source_version->>0)::tid
		AND c.xmin=(p.source_version->>1)::xid
	LIMIT 1
`

const readPageSQL = `
	WITH incoming AS MATERIALIZED (
		SELECT ` + incomingColumns + `
		FROM follower_edges WHERE followed_pubkey=$1 AND follower_pubkey >= $2
		ORDER BY follower_pubkey LIMIT $3
	)
	SELECT i.follower_pubkey, i.edge_version, COALESCE(proof.version,''),
		NOT i.eligible OR COALESCE(proof.target_present,false)
	FROM incoming i
	LEFT JOIN LATERAL (
		SELECT ` + sourceVersion + `,
			jsonb_typeof(c.contacts_json)='array' AND c.contacts_json ? $1 AS target_present
		` + sourceLookup + `
	) proof ON true
	ORDER BY i.follower_pubkey
`

const decisionCTEs = `
	WITH incoming AS MATERIALIZED (
		SELECT ` + incomingColumns + `
		FROM follower_edges WHERE followed_pubkey=$1
		ORDER BY follower_pubkey LIMIT $2
	), checked AS (
		SELECT count(*) AS candidates, count(*) FILTER (WHERE i.eligible) AS valid,
			bool_and((p.edge_version=i.edge_version AND
				CASE WHEN i.eligible THEN projection.present ELSE p.source_version IS NULL END)
				IS TRUE) AS same
		FROM incoming i
		LEFT JOIN pg_temp.verified_observed_sources p ON p.follower=i.follower_pubkey
		LEFT JOIN LATERAL (` + compareSourceLookup + `) projection ON true
	), decision AS (
		SELECT valid, CASE WHEN candidates<>$3 OR (candidates<>0 AND same IS NOT TRUE) THEN 'changed'
		    WHEN valid=0 AND NOT EXISTS (
		        SELECT FROM contact_lists_latest WHERE pubkey=$1
		        UNION ALL SELECT FROM profiles_latest WHERE pubkey=$1
		    ) THEN 'unassessed_target'
		    ELSE 'ready' END AS status
		FROM checked
	)`

const compareSQL = decisionCTEs + ` SELECT status FROM decision`

const publishSQL = decisionCTEs + `, stored AS (
		UPDATE observed_follower_certificates c SET follower_count=d.valid, certified_at=clock_timestamp()
		FROM decision d WHERE c.pubkey=$1 AND d.status='ready'
		RETURNING c.pubkey
	)
	SELECT status FROM decision
`
