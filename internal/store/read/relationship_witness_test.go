package read

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

// This test-only reader accepts witnesses captured by trusted application
// state from a definitive signed-evidence check. Neither the source ID nor
// the expected status is evidence if supplied by an untrusted caller.
const witnessCeiling = 8000

type relationshipWitness struct {
	pair    readmodel.FollowPair
	eventID string
	present bool
}

type witnessMismatch struct {
	index  int
	reason string
}

type witnessReader interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func verifyRelationshipWitnesses(ctx context.Context, db witnessReader, witnesses []relationshipWitness) ([]witnessMismatch, error) {
	if len(witnesses) < 1 || len(witnesses) > witnessCeiling {
		return nil, fmt.Errorf("witness count must be between 1 and %d", witnessCeiling)
	}
	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	followers, followed := make([]string, len(witnesses)), make([]string, len(witnesses))
	events, expected := make([]string, len(witnesses)), make([]bool, len(witnesses))
	for i, w := range witnesses {
		followers[i], followed[i], events[i], expected[i] = w.pair.FollowerPubkey, w.pair.FollowedPubkey, w.eventID, w.present
	}
	// The requested width changes join plans materially. A cached generic
	// plan estimates only a handful of input rows, then can cross nested
	// scans of witness sets when finalizing thousands of pairs.
	rows, err := db.Query(ctx, witnessVerificationSQL, pgx.QueryExecModeExec, followers, followed, events, expected)
	if err != nil {
		return nil, fmt.Errorf("verify relationship witnesses: %w", err)
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, fmt.Errorf("witness verification did not return its result: %v", rows.Err())
	}
	var checked int
	var positions []int64
	var reasons []string
	if err := rows.Scan(&checked, &positions, &reasons); err != nil {
		return nil, err
	}
	if checked != len(witnesses) || len(positions) != len(reasons) || rows.Next() {
		return nil, fmt.Errorf("witness verification returned incomplete or inconsistent evidence")
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	mismatches := make([]witnessMismatch, len(positions))
	for i, pos := range positions {
		mismatches[i] = witnessMismatch{index: int(pos) - 1, reason: reasons[i]}
	}
	return mismatches, nil
}

// Exact signed membership was already checked under each immutable event ID.
// Recheck the latest accepted ID and timestamps, the projection coordinate and
// the requested pair's projected membership and edge provenance. The forward
// and inverse checks use the same statement snapshot and compare both states.
const witnessVerificationSQL = `
	WITH witnesses AS MATERIALIZED (
		SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::bool[])
			WITH ORDINALITY AS w(follower, followed, event_id, expected, ord)
	), sources AS MATERIALIZED (
		SELECT source.pubkey, winner.id, winner.created_at, c.contacts_json,
		       CASE WHEN winner.verification_over_budget THEN 'verification_over_budget'
		            WHEN winner.id IS NULL AND winner.has_history THEN 'deleted_winner'
		            WHEN winner.id IS NULL THEN 'source_missing'
		            WHEN r.event_id IS DISTINCT FROM winner.id OR r.created_at IS DISTINCT FROM winner.created_at
		              OR c.event_id IS DISTINCT FROM winner.id OR c.created_at IS DISTINCT FROM winner.created_at
		              THEN 'projection_pending'
		            WHEN jsonb_typeof(c.contacts_json) IS DISTINCT FROM 'array' THEN 'projection_inconsistent'
		            WHEN jsonb_array_length(c.contacts_json) > 32768 THEN 'verification_over_budget'
		            ELSE 'ready'
		       END AS state
		FROM (SELECT DISTINCT follower AS pubkey FROM witnesses) source
		` + nostr.NewestAcceptedContactListSQL + `
		LEFT JOIN LATERAL (
			SELECT event_id, created_at FROM replaceable_state
			WHERE pubkey=source.pubkey AND kind=3 AND d_tag='' LIMIT 1
		) r ON true
		LEFT JOIN LATERAL (
			SELECT event_id, created_at, contacts_json FROM contact_lists_latest WHERE pubkey=source.pubkey LIMIT 1
		) c ON true
	), requested AS MATERIALIZED (
		SELECT follower, event_id, array_agg(followed) AS targets
		FROM witnesses GROUP BY follower, event_id
	), comparable AS MATERIALIZED (
		SELECT s.pubkey, s.contacts_json, w.targets
		FROM requested w JOIN sources s ON s.pubkey=w.follower AND s.state='ready' AND s.id=w.event_id
	), projected AS MATERIALIZED (
		SELECT source.pubkey, ARRAY(
			SELECT DISTINCT item #>> '{}'
			FROM jsonb_array_elements(source.contacts_json) item
			WHERE jsonb_typeof(item)='string' AND item #>> '{}' = ANY(source.targets)
		) AS followed
		FROM comparable source
	), checks AS MATERIALIZED (
		SELECT w.ord, CASE
		    WHEN s.id IS NOT NULL AND s.id <> w.event_id AND s.state <> 'verification_over_budget' THEN 'source_changed'
		    WHEN s.state <> 'ready' THEN s.state
		    WHEN (w.followed = ANY(p.followed)) IS DISTINCT FROM w.expected
		      OR (fe.source_event_id IS NOT NULL) IS DISTINCT FROM w.expected
		      OR (fe.source_event_id IS NOT NULL AND (fe.source_event_id <> w.event_id
		          OR fe.contact_list_created_at <> s.created_at)) THEN 'projection_inconsistent'
		END AS reason
		FROM witnesses w
		JOIN sources s ON s.pubkey=w.follower
		LEFT JOIN projected p ON p.pubkey=w.follower
		LEFT JOIN LATERAL (
			SELECT source_event_id, contact_list_created_at FROM follower_edges
			WHERE followed_pubkey=w.followed AND follower_pubkey=w.follower
			LIMIT 1
		) fe ON s.state='ready' AND s.id=w.event_id
	)
	SELECT count(*), array_agg(ord ORDER BY ord) FILTER (WHERE reason IS NOT NULL),
	       array_agg(reason ORDER BY ord) FILTER (WHERE reason IS NOT NULL)
	FROM checks
`

func relationshipWitnessFixture(t testing.TB, authors int) *pgxpool.Pool {
	t.Helper()
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "relationship witness replay"), "relationshipwitness")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	statements := []string{
		`INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json)
		 SELECT lpad(to_hex(i*10+v),64,'0'),lpad(to_hex(i),64,'0'),3,v,
		        'fixture','',jsonb_build_object('tags', (
		             SELECT jsonb_agg(jsonb_build_array('p',lpad(to_hex(200000+j),64,'0')))
		             FROM generate_series(1,case when i = 1 then 3000 else i % 30 + 1 end) j
		        ))
		 FROM generate_series(1,$1::integer) i, LATERAL generate_series(1,i % 4 + 1) v`,
		`INSERT INTO replaceable_state(pubkey,kind,d_tag,event_id,created_at,derivation_version)
		 SELECT DISTINCT ON(pubkey) pubkey,kind,'',id,created_at,1 FROM events ORDER BY pubkey,created_at DESC`,
		`INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version)
		 SELECT r.pubkey,r.event_id,r.created_at,(SELECT jsonb_agg(tag->1) FROM jsonb_array_elements(e.raw_json->'tags') tag),1
		 FROM replaceable_state r JOIN events e ON e.id = r.event_id`,
		`INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		 SELECT target,pubkey,event_id,created_at,1 FROM contact_lists_latest c CROSS JOIN LATERAL jsonb_array_elements_text(c.contacts_json) target`,
		`ANALYZE events, replaceable_state, contact_lists_latest, follower_edges`,
	}
	for i, stmt := range statements {
		var args []any
		if i == 0 {
			args = []any{authors}
		}
		if _, err := pool.Exec(ctx, stmt, args...); err != nil {
			t.Fatalf("seed witness fixture step %d: %v", i, err)
		}
	}
	return pool
}

func makeRelationshipWitness(i, target int, present bool) relationshipWitness {
	return relationshipWitness{
		pair:    readmodel.FollowPair{FollowerPubkey: fmt.Sprintf("%064x", i), FollowedPubkey: fmt.Sprintf("%064x", 200000+target)},
		eventID: fmt.Sprintf("%064x", i*10+i%4+1), present: present,
	}
}

func TestRelationshipWitnessReplay(t *testing.T) {
	pool := relationshipWitnessFixture(t, 3)
	ctx := t.Context()
	aPresent, aAbsent := makeRelationshipWitness(1, 1, true), makeRelationshipWitness(1, 3001, false)
	bPresent := makeRelationshipWitness(2, 1, true)
	cPresent := makeRelationshipWitness(3, 1, true)
	witnesses := []relationshipWitness{aPresent, aAbsent, bPresent, cPresent}
	check := func(db witnessReader, expected ...witnessMismatch) {
		t.Helper()
		actual, err := verifyRelationshipWitnesses(ctx, db, witnesses)
		if err != nil || len(actual) != len(expected) {
			t.Fatalf("mismatches = %+v, want %+v (%v)", actual, expected, err)
		}
		for i, m := range actual {
			if m != expected[i] {
				t.Fatalf("mismatch %d = %+v, want %+v", i, m, expected[i])
			}
		}
	}
	// The witness is recorded only after the actual signed-evidence reader
	// returns the expected verdict and source event ID.
	pairs := []readmodel.FollowPair{aPresent.pair, aAbsent.pair, bPresent.pair, cPresent.pair}
	prior, err := New(pool).ReadFollowEvidence(ctx, pairs)
	if err != nil || len(prior) != len(witnesses) {
		t.Fatalf("read full prior evidence: %+v, %v", prior, err)
	}
	for i, item := range prior {
		if item.SourceEventID == nil || *item.SourceEventID != witnesses[i].eventID ||
			(item.Status != "present" && item.Status != "absent") || (item.Status == "present") != witnesses[i].present {
			t.Fatalf("initial witness %d was not verified: %+v", i, item)
		}
	}
	check(pool)

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	check(tx)
	newID := strings.Repeat("a", 64)
	// Accept a new raw list in a separate transaction while the prior
	// reader owns its snapshot. The projections are still untouched.
	if _, err := pool.Exec(ctx, "INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json) VALUES($1,$2,99,3,'fixture','','{\"tags\":[]}')", newID, aPresent.pair.FollowerPubkey); err != nil {
		t.Fatal(err)
	}
	check(tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	changed := []witnessMismatch{{0, "source_changed"}, {1, "source_changed"}}
	check(pool, changed...)

	// Retained edge under a wrong source, including when target
	// membership in the projected list itself is unchanged.
	if _, err := pool.Exec(ctx, "UPDATE follower_edges SET source_event_id=$3 WHERE follower_pubkey=$1 AND followed_pubkey=$2",
		bPresent.pair.FollowerPubkey, bPresent.pair.FollowedPubkey, newID); err != nil {
		t.Fatal(err)
	}
	check(pool, append(changed, witnessMismatch{2, "projection_inconsistent"})...)
	if _, err := pool.Exec(ctx, "UPDATE follower_edges SET source_event_id=$3 WHERE follower_pubkey=$1 AND followed_pubkey=$2",
		bPresent.pair.FollowerPubkey, bPresent.pair.FollowedPubkey, bPresent.eventID); err != nil {
		t.Fatal(err)
	}
	check(pool, changed...)
	// A replacement projection with the same event ID may still be
	// inconsistent. This catches corruption even with a correct edge.
	if _, err := pool.Exec(ctx, "UPDATE contact_lists_latest SET contacts_json='[]' WHERE pubkey=$1", bPresent.pair.FollowerPubkey); err != nil {
		t.Fatal(err)
	}
	check(pool, append(changed, witnessMismatch{2, "projection_inconsistent"})...)

	// A formerly absent pair gains an erroneous edge for the exact same
	// winner. The expected negative witness cannot authorize a decision.
	cAbsent := makeRelationshipWitness(3, 3001, false)
	witnesses[3] = cAbsent
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges(follower_pubkey,followed_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT pubkey,$2,event_id,created_at,1 FROM contact_lists_latest WHERE pubkey=$1`,
		cAbsent.pair.FollowerPubkey, cAbsent.pair.FollowedPubkey); err != nil {
		t.Fatal(err)
	}
	check(pool, append(changed, witnessMismatch{2, "projection_inconsistent"}, witnessMismatch{3, "projection_inconsistent"})...)

	// Delete the accepted coordinate and withhold the retained edge's
	// positive proof even though the edge itself was not rebuilt yet.
	deletionID := strings.Repeat("b", 64)
	if _, err := pool.Exec(ctx, "INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json) VALUES($1,$2,99,5,'fixture','','{}')",
		deletionID, cPresent.pair.FollowerPubkey); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO deletion_addresses(event_id,pubkey,kind,d_tag,created_at) VALUES($1,$2,3,'',99)",
		deletionID, cPresent.pair.FollowerPubkey); err != nil {
		t.Fatal(err)
	}
	check(pool, append(changed, witnessMismatch{2, "projection_inconsistent"}, witnessMismatch{3, "deleted_winner"})...)

	if _, err := verifyRelationshipWitnesses(ctx, pool, make([]relationshipWitness, witnessCeiling+1)); err == nil {
		t.Fatal("request beyond the witness ceiling was accepted")
	}
}

func BenchmarkRelationshipWitnessReplay(b *testing.B) {
	pool := relationshipWitnessFixture(b, witnessCeiling+1)
	for _, shape := range []struct {
		size int
		hub  bool
	}{{2000, false}, {witnessCeiling, false}, {2000, true}, {witnessCeiling, true}} {
		b.Run(fmt.Sprintf("%d/hub=%t", shape.size, shape.hub), func(b *testing.B) {
			witnesses := make([]relationshipWitness, shape.size)
			for i := range witnesses {
				if shape.hub {
					witnesses[i] = makeRelationshipWitness(1, 2000+i, i <= 1000)
				} else {
					author, target, follows := i+2, 1, i%2 == 0
					if !follows {
						target = 3010
					}
					witnesses[i] = makeRelationshipWitness(author, target, follows)
				}
			}
			for b.Loop() {
				mismatches, err := verifyRelationshipWitnesses(b.Context(), pool, witnesses)
				if err != nil || len(mismatches) != 0 {
					b.Fatalf("witness mismatches = %d (%v)", len(mismatches), err)
				}
			}
		})
	}
}
