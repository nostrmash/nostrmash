package read

import (
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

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

func makeRelationshipWitness(i, target int, present bool) readmodel.FollowWitness {
	status := "absent"
	if present {
		status = "present"
	}
	return readmodel.FollowWitness{
		FollowPair:    readmodel.FollowPair{FollowerPubkey: fmt.Sprintf("%064x", i), FollowedPubkey: fmt.Sprintf("%064x", 200000+target)},
		SourceEventID: fmt.Sprintf("%064x", i*10+i%4+1), Status: status,
	}
}

func TestRelationshipWitnessReplay(t *testing.T) {
	t.Run("legacy", func(t *testing.T) { testRelationshipWitnessReplay(t, false) })
	t.Run("binary shadow", func(t *testing.T) { testRelationshipWitnessReplay(t, true) })
}

func testRelationshipWitnessReplay(t *testing.T, binaryShadow bool) {
	t.Helper()
	pool := relationshipWitnessFixture(t, 3)
	ctx := t.Context()
	if binaryShadow {
		if _, err := pool.Exec(ctx, `
			INSERT INTO binary_graph_control(mirror_enabled) VALUES(true);
			SELECT graph_seed_signer(pubkey) FROM contact_lists_latest ORDER BY pubkey
		`); err != nil {
			t.Fatal(err)
		}
	}
	aPresent, aAbsent := makeRelationshipWitness(1, 1, true), makeRelationshipWitness(1, 3001, false)
	bPresent := makeRelationshipWitness(2, 1, true)
	cPresent := makeRelationshipWitness(3, 1, true)
	witnesses := []readmodel.FollowWitness{aPresent, aAbsent, bPresent, cPresent}
	check := func(db contactEvidenceReader, expected ...readmodel.FollowWitnessMismatch) {
		t.Helper()
		result, err := verifyRelationshipWitnessesForGraph(ctx, db, witnesses, binaryShadow)
		actual := result.Mismatches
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
	pairs := []readmodel.FollowPair{aPresent.FollowPair, aAbsent.FollowPair, bPresent.FollowPair, cPresent.FollowPair}
	prior, err := New(pool).ReadFollowEvidence(ctx, pairs)
	if err != nil || len(prior) != len(witnesses) {
		t.Fatalf("read full prior evidence: %+v, %v", prior, err)
	}
	for i, item := range prior {
		if item.SourceEventID == nil || *item.SourceEventID != witnesses[i].SourceEventID ||
			(item.Status != "present" && item.Status != "absent") || item.Status != witnesses[i].Status {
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
	if _, err := pool.Exec(ctx, "INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json) VALUES($1,$2,99,3,'fixture','','{\"tags\":[]}')", newID, aPresent.FollowPair.FollowerPubkey); err != nil {
		t.Fatal(err)
	}
	check(tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	changed := []readmodel.FollowWitnessMismatch{{Index: 0, Reason: "source_changed"}, {Index: 1, Reason: "source_changed"}}
	check(pool, changed...)

	// Retained edge under a wrong source, including when target
	// membership in the projected list itself is unchanged.
	setWitnessSource := func(id string) {
		t.Helper()
		if binaryShadow {
			if _, err := pool.Exec(ctx, "INSERT INTO graph_source_proofs(source,event_id) VALUES(decode($1,'hex'),$1) ON CONFLICT DO NOTHING", id); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, "UPDATE follower_edges_binary SET source=decode($3,'hex') WHERE follower=decode($1,'hex') AND followed=decode($2,'hex')",
				bPresent.FollowPair.FollowerPubkey, bPresent.FollowPair.FollowedPubkey, id); err != nil {
				t.Fatal(err)
			}
		} else if _, err := pool.Exec(ctx, "UPDATE follower_edges SET source_event_id=$3 WHERE follower_pubkey=$1 AND followed_pubkey=$2",
			bPresent.FollowPair.FollowerPubkey, bPresent.FollowPair.FollowedPubkey, id); err != nil {
			t.Fatal(err)
		}
	}
	setWitnessSource(newID)
	check(pool, append(changed, readmodel.FollowWitnessMismatch{Index: 2, Reason: "projection_inconsistent"})...)
	setWitnessSource(bPresent.SourceEventID)
	check(pool, changed...)
	// A replacement projection with the same event ID may still be
	// inconsistent. This catches corruption even with a correct edge.
	if _, err := pool.Exec(ctx, "UPDATE contact_lists_latest SET contacts_json='[]' WHERE pubkey=$1", bPresent.FollowPair.FollowerPubkey); err != nil {
		t.Fatal(err)
	}
	check(pool, append(changed, readmodel.FollowWitnessMismatch{Index: 2, Reason: "projection_inconsistent"})...)

	// A formerly absent pair gains an erroneous edge for the exact same
	// winner. The expected negative witness cannot authorize a decision.
	cAbsent := makeRelationshipWitness(3, 3001, false)
	witnesses[3] = cAbsent
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges(follower_pubkey,followed_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT pubkey,$2,event_id,created_at,1 FROM contact_lists_latest WHERE pubkey=$1`,
		cAbsent.FollowPair.FollowerPubkey, cAbsent.FollowPair.FollowedPubkey); err != nil {
		t.Fatal(err)
	}
	check(pool, append(changed, readmodel.FollowWitnessMismatch{Index: 2, Reason: "projection_inconsistent"}, readmodel.FollowWitnessMismatch{Index: 3, Reason: "projection_inconsistent"})...)

	// Delete the accepted coordinate and withhold the retained edge's
	// positive proof even though the edge itself was not rebuilt yet.
	deletionID := strings.Repeat("b", 64)
	if _, err := pool.Exec(ctx, "INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json) VALUES($1,$2,99,5,'fixture','','{}')",
		deletionID, cPresent.FollowPair.FollowerPubkey); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO deletion_addresses(event_id,pubkey,kind,d_tag,created_at) VALUES($1,$2,3,'',99)",
		deletionID, cPresent.FollowPair.FollowerPubkey); err != nil {
		t.Fatal(err)
	}
	check(pool, append(changed, readmodel.FollowWitnessMismatch{Index: 2, Reason: "projection_inconsistent"}, readmodel.FollowWitnessMismatch{Index: 3, Reason: "deleted_winner"})...)

	if _, err := verifyRelationshipWitnesses(ctx, pool, make([]readmodel.FollowWitness, readmodel.MaxFollowWitnesses+1)); err == nil {
		t.Fatal("request beyond the witness ceiling was accepted")
	}
}

func BenchmarkRelationshipWitnessReplay(b *testing.B) {
	pool := relationshipWitnessFixture(b, readmodel.MaxFollowWitnesses+1)
	for _, shape := range []struct {
		size int
		hub  bool
	}{{2000, false}, {readmodel.MaxFollowWitnesses, false}, {2000, true}, {readmodel.MaxFollowWitnesses, true}} {
		b.Run(fmt.Sprintf("%d/hub=%t", shape.size, shape.hub), func(b *testing.B) {
			witnesses := make([]readmodel.FollowWitness, shape.size)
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
				result, err := verifyRelationshipWitnesses(b.Context(), pool, witnesses)
				mismatches := result.Mismatches
				if err != nil || len(mismatches) != 0 {
					b.Fatalf("witness mismatches = %d (%v)", len(mismatches), err)
				}
			}
		})
	}
}
