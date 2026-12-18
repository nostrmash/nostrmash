package derivation_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

// Test qualification with the real SGI statement policies applied to binary
// transition rows. Neither migration nor application can call these adapters.
func installBinarySGIFixture(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := t.Context()
	adapt := func(source, target string, changes ...string) {
		t.Helper()
		var definition string
		if err := pool.QueryRow(ctx, "SELECT pg_get_functiondef($1::regprocedure)", source).Scan(&definition); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < len(changes); i += 2 {
			if !strings.Contains(definition, changes[i]) {
				t.Fatalf("fixture contract changed in %s: %q", source, changes[i])
			}
			definition = strings.ReplaceAll(definition, changes[i], changes[i+1])
		}
		name := strings.SplitN(source, "(", 2)[0]
		definition = strings.Replace(definition, name+"(", target+"(", 1)
		if _, err := pool.Exec(ctx, definition); err != nil {
			t.Fatal(err)
		}
	}
	const endpoints = "encode(followed,''hex'') AS followed_pubkey, encode(follower,''hex'') AS follower_pubkey"
	const proof = endpoints + ", encode(source,''hex'') AS source_event_id, contact_list_created_at"
	adapt("apply_observed_follower_certificate_deltas()", "binary_apply_observed_fixture",
		"SELECT followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at\n            FROM inserted_edges", "SELECT "+proof+" FROM inserted_edges",
		"SELECT followed_pubkey, follower_pubkey FROM deleted_edges", "SELECT "+endpoints+" FROM deleted_edges")
	const oldEdges = "(SELECT encode(followed,'hex') AS followed_pubkey, encode(follower,'hex') AS follower_pubkey FROM qualification_old)"
	const newEdges = "(SELECT encode(followed,'hex') AS followed_pubkey, encode(follower,'hex') AS follower_pubkey FROM qualification_new)"
	adapt("mark_qualified_audience_edges_dirty()", "binary_mark_qualified_fixture",
		"FROM qualification_old", "FROM "+oldEdges,
		"FROM qualification_new", "FROM "+newEdges)
	adapt("certify_observed_follower_count(text,integer)", "binary_certify_observed_fixture",
		"FROM follower_edges", "FROM follower_edges_binary",
		"WHERE followed_pubkey = p_pubkey", "WHERE followed = graph_canonical_key(p_pubkey)",
		"ORDER BY follower_pubkey", "ORDER BY follower",
		"SELECT follower_pubkey, source_event_id, contact_list_created_at", `SELECT encode(follower,'hex') AS follower_pubkey,
		        encode(source,'hex') AS source_event_id, contact_list_created_at`)
	if _, err := pool.Exec(ctx, `
		CREATE TRIGGER binary_observed_insert AFTER INSERT ON follower_edges_binary
		  REFERENCING NEW TABLE AS inserted_edges FOR EACH STATEMENT EXECUTE FUNCTION binary_apply_observed_fixture();
		CREATE TRIGGER binary_observed_delete AFTER DELETE ON follower_edges_binary
		  REFERENCING OLD TABLE AS deleted_edges FOR EACH STATEMENT EXECUTE FUNCTION binary_apply_observed_fixture();
		CREATE TRIGGER binary_qualified_insert AFTER INSERT ON follower_edges_binary
		  REFERENCING NEW TABLE AS qualification_new FOR EACH STATEMENT EXECUTE FUNCTION binary_mark_qualified_fixture();
		CREATE TRIGGER binary_qualified_delete AFTER DELETE ON follower_edges_binary
		  REFERENCING OLD TABLE AS qualification_old FOR EACH STATEMENT EXECUTE FUNCTION binary_mark_qualified_fixture();
	`); err != nil {
		t.Fatal(err)
	}
}

func signedGraphRehearsal(t *testing.T, key *btcec.PrivateKey, at time.Time, targets []string) (model.Event, [][]string) {
	t.Helper()
	pubkey := hex.EncodeToString(schnorr.SerializePubKey(key.PubKey()))
	tags := make([][]string, len(targets))
	for i, target := range targets {
		tags[i] = []string{"p", target}
	}
	unsigned, err := json.Marshal([]any{0, pubkey, at.Unix(), 3, tags, ""})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(unsigned)
	signature, err := schnorr.Sign(key, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	id, sig := hex.EncodeToString(digest[:]), hex.EncodeToString(signature.Serialize())
	raw, err := json.Marshal(map[string]any{"id": id, "sig": sig, "pubkey": pubkey, "created_at": at.Unix(),
		"kind": 3, "content": "", "tags": tags})
	if err != nil || !nostr.ParseAndValidate(raw, nostr.Options{}).Valid() {
		t.Fatalf("invalid disposable signed contact list: %v", err)
	}
	return model.Event{ID: id, Pubkey: pubkey, CreatedAt: at.Unix(), Kind: 3, Sig: sig, RawJSON: raw, FirstSeenAt: at}, tags
}

// Apply only the candidate's membership write under the same signed winner
// and SGI locks. Existing history and profile side effects remain controlled
// by the real projector and require separate full-writer qualification.
func replaceBinaryMembershipFixture(ctx context.Context, pool *pgxpool.Pool, event model.Event, old, next []string) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT relay_intel_lock_coordinate($1,3,'')", event.Pubkey); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "SELECT lock_observed_follower_certificates($1,$2)", old, next); err != nil {
			return err
		}
		payload, err := json.Marshal(next)
		if err != nil {
			return err
		}
		winner, err := tx.Exec(ctx, `
			INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version)
			SELECT r.pubkey,r.event_id,r.created_at,$4,1
			FROM replaceable_state r JOIN events e ON e.id=r.event_id
			WHERE (r.pubkey,r.kind,r.d_tag,r.event_id,r.created_at)=($1,3,'',$2,$3)
			  AND (e.pubkey,e.kind,e.created_at)=($1,3,$3) AND NOT relay_intel_deleted($1,3,'',$2,$3)
			ON CONFLICT(pubkey) DO UPDATE SET event_id=EXCLUDED.event_id,created_at=EXCLUDED.created_at,
			  contacts_json=EXCLUDED.contacts_json
		`, event.Pubkey, event.ID, event.CreatedAt, payload)
		if err != nil || winner.RowsAffected() == 0 {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO graph_source_proofs SELECT graph_canonical_key($1),$1 ON CONFLICT DO NOTHING`, event.ID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM follower_edges_binary WHERE follower=graph_canonical_key($1)`, event.Pubkey); err != nil {
			return err
		}
		if len(next) == 0 {
			return nil
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO follower_edges_binary(followed,follower,source,contact_list_created_at,derivation_version,updated_at)
			SELECT graph_canonical_key(p),graph_canonical_key($2),graph_canonical_key($3),$4,1,now()
			FROM unnest($1::text[]) p`, next, event.Pubkey, event.ID, event.CreatedAt)
		return err
	})
}

func TestBinaryOnlyMembershipPreservesSGITransitionEvidence(t *testing.T) {
	ctx := t.Context()
	targets := []string{fmt.Sprintf("%064x", 1001), fmt.Sprintf("%064x", 1002), fmt.Sprintf("%064x", 1003)}
	key, _ := btcec.PrivKeyFromBytes([]byte{27})
	now := time.Now().UTC().Truncate(time.Second)
	first, tags := signedGraphRehearsal(t, key, now.Add(-time.Minute), targets[:2])
	second, nextTags := signedGraphRehearsal(t, key, now, targets[1:])
	type observation struct {
		certificates string
		dirty        string
		proofs       int
		edges        int
		remaining    int
		afterCascade string
	}
	results := make([]observation, 0, 2)
	for _, binary := range []bool{false, true} {
		pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
		derivationbootstrap.MustMigrate(t, ctx, pool, "binary-only-sgi-fixture")
		writer := store.NewPostgresStore(pool)
		project := derivation.NewHandlers(pool)
		if binary {
			installBinarySGIFixture(t, pool)
		}
		for _, target := range targets[:2] {
			if _, err := pool.Exec(ctx, "SELECT enroll_observed_follower_certificate($1)", target); err != nil {
				t.Fatal(err)
			}
		}
		certify := "SELECT certify_observed_follower_count($1,10)"
		if binary {
			certify = "SELECT binary_certify_observed_fixture($1,10)"
		}
		exec := func(statement string, args ...any) {
			t.Helper()
			if _, err := pool.Exec(ctx, statement, args...); err != nil {
				t.Fatal(err)
			}
		}
		apply := func(e model.Event, old, updated []string) error {
			if binary {
				return replaceBinaryMembershipFixture(ctx, pool, e, old, updated)
			}
			return project.ProjectContactListsLatest(ctx, e.ID)
		}
		for i, e := range []model.Event{first, second} {
			input := [][][]string{tags, nextTags}[i]
			if err := writer.InsertCanonicalEvent(ctx, e, input, "wss://graph.fixture", now); err != nil {
				t.Fatal(err)
			}
			if err := project.UpdateReplaceableState(ctx, e.ID); err != nil {
				t.Fatal(err)
			}
			var old []string
			if i == 1 {
				old = targets[:2]
			}
			started := time.Now()
			if err := apply(e, old, targets[i:i+2]); err != nil {
				t.Fatal(err)
			}
			t.Logf("binary=%t signed replacement step=%d fixture latency=%s", binary, i, time.Since(started))
			if i == 0 {
				for _, target := range targets[:2] {
					var status string
					if err := pool.QueryRow(ctx, certify, target).Scan(&status); err != nil || status != "ready" {
						t.Fatalf("initial observed certificate: %q %v", status, err)
					}
				}
				exec("UPDATE qualified_audience_publication SET phase='preparing',expires_at=now()+interval '1 hour'")
			}
		}
		if err := apply(first, targets[1:], targets[:2]); err != nil {
			t.Fatal(err)
		}
		var observed observation
		const counts = `SELECT coalesce(string_agg(follower_count::text,',' ORDER BY pubkey),'') FROM observed_follower_certificates`
		if err := pool.QueryRow(ctx, counts).Scan(&observed.certificates); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*)::text FROM qualified_audience_dirty_targets`).Scan(&observed.dirty); err != nil {
			t.Fatal(err)
		}
		edgeCount := "SELECT count(*) FROM follower_edges"
		proofCount := "SELECT count(*) FROM events WHERE kind=3"
		if binary {
			var wide int
			if err := pool.QueryRow(ctx, edgeCount).Scan(&wide); err != nil || wide != 0 {
				t.Fatalf("binary fixture wrote to text edge storage: %d %v", wide, err)
			}
			edgeCount = "SELECT count(*) FROM follower_edges_binary"
			proofCount = "SELECT count(*) FROM graph_source_proofs"
		}
		if err := pool.QueryRow(ctx, edgeCount).Scan(&observed.edges); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(ctx, proofCount).Scan(&observed.proofs); err != nil {
			t.Fatal(err)
		}
		if binary {
			recoverTextGraphWinner(t, pool, second, targets[1:])
		}
		exec("DELETE FROM events WHERE id=$1", second.ID)
		if err := pool.QueryRow(ctx, edgeCount).Scan(&observed.remaining); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(ctx, counts).Scan(&observed.afterCascade); err != nil {
			t.Fatal(err)
		}
		results = append(results, observed)
	}
	want := observation{certificates: "0,1", dirty: "3", proofs: 2, edges: 2, remaining: 0, afterCascade: "0,0"}
	if !reflect.DeepEqual(results, []observation{want, want}) {
		t.Fatalf("binary membership changed signed or SGI evidence: %+v, want %+v per layout", results, want)
	}
}

func recoverTextGraphWinner(t *testing.T, binary *pgxpool.Pool, candidate model.Event, want []string) {
	t.Helper()
	ctx := t.Context()
	var raw []byte
	// Resolve through the current winner as well as the proof dictionary.
	// An older signed list can be valid and still be ineligible for recovery.
	if err := binary.QueryRow(ctx, `SELECT e.raw_json FROM contact_lists_latest w
		JOIN graph_source_proofs p ON p.event_id=w.event_id JOIN events e ON e.id=p.event_id
		WHERE w.pubkey=$1 AND e.pubkey=w.pubkey AND e.kind=3 AND e.created_at=w.created_at`, candidate.Pubkey).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	signed := nostr.ParseAndValidate(raw, nostr.Options{})
	if !signed.Valid() || signed.Event.ID != candidate.ID || signed.Event.Pubkey != candidate.Pubkey {
		t.Fatal("binary authority did not return the exact signed winner")
	}
	recovery := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, recovery, "recover-legacy-graph-from-current-proof")
	e := signed.Event
	canonical := model.Event{ID: e.ID, Pubkey: e.Pubkey, Sig: e.Sig, Kind: e.Kind, CreatedAt: e.CreatedAt,
		Content: e.Content, FirstSeenAt: candidate.FirstSeenAt, RawJSON: signed.RawJSON}
	if err := store.NewPostgresStore(recovery).InsertCanonicalEvent(ctx, canonical, e.Tags, "wss://graph.fixture", candidate.FirstSeenAt); err != nil {
		t.Fatal(err)
	}
	// Simulate resumption after the signed source committed but the projector
	// did not run. Retry the ordinary legacy projector twice.
	for i := 0; i < 2; i++ {
		project := derivation.NewHandlers(recovery)
		if err := project.UpdateReplaceableState(ctx, e.ID); err != nil {
			t.Fatal(err)
		}
		if err := project.ProjectContactListsLatest(ctx, e.ID); err != nil {
			t.Fatal(err)
		}
	}
	var actual []string
	var matching bool
	var historical int
	if err := recovery.QueryRow(ctx, `SELECT array_agg(followed_pubkey ORDER BY followed_pubkey),
		bool_and(source_event_id=$2 AND contact_list_created_at=$3), (SELECT count(*) FROM follower_gain_events)
		FROM follower_edges WHERE follower_pubkey=$1`,
		e.Pubkey, e.ID, e.CreatedAt).Scan(&actual, &matching, &historical); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(actual, want) || !matching || historical != 0 {
		t.Fatalf("legacy recovery mismatch: edges=%v proof=%t created gains=%d", actual, matching, historical)
	}
}
