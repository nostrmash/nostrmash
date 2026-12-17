package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestPersistFallbackProfileEnqueuesCanonicalJobs(t *testing.T) {
	ctx := context.Background()
	dbURL := testDatabaseURL(t)
	pool := setupSchemaPool(t, ctx, dbURL)
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")

	s := NewPostgresStore(pool)
	private, public := btcec.PrivKeyFromBytes([]byte("signed profile fixture key"))
	pubkey := hex.EncodeToString(schnorr.SerializePubKey(public))
	const createdAt int64 = 1712000000
	const content = `{"name":"profile fixture","about":"synthetic"}`
	tags := [][]string{{"client", "", "third"}, {"client", "", "third"}}
	logical, err := json.Marshal([]any{0, pubkey, createdAt, 0, tags, content})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(logical)
	sig, err := schnorr.Sign(private, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	id := hex.EncodeToString(digest[:])
	raw, err := json.Marshal(map[string]any{
		"id": id, "pubkey": pubkey, "created_at": createdAt, "kind": 0, "tags": tags,
		"content": content, "sig": hex.EncodeToString(sig.Serialize()), "extension": []any{"one", nil},
	})
	if err != nil {
		t.Fatal(err)
	}
	earliest := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
	pp := readmodel.ObservedProfile{Profile: readmodel.Profile{Pubkey: pubkey, MetadataEventID: id, MetadataCreatedAt: createdAt}}
	if err := s.PersistFallbackProfile(ctx, pp); err == nil {
		t.Fatal("profile without a signed observation was accepted")
	}
	pp.RelayObservations = []readmodel.RelayEventObservation{
		{RawJSON: raw, RelayURL: "wss://two.example", ObservedAt: earliest.Add(10 * time.Second)},
		{RawJSON: raw, RelayURL: "wss://one.example", ObservedAt: earliest},
	}
	mismatched := pp
	mismatched.Pubkey = "different-author"
	if err := s.PersistFallbackProfile(ctx, mismatched); err == nil {
		t.Fatal("profile for a different author was accepted")
	}
	if _, err := s.GetEventRawByID(ctx, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rejected profile made a canonical write: %v", err)
	}
	if err := s.PersistFallbackProfile(ctx, pp); err != nil {
		t.Fatalf("persist fallback profile: %v", err)
	}
	// Re-persisting the same profile should remain idempotent.
	if err := s.PersistFallbackProfile(ctx, pp); err != nil {
		t.Fatalf("persist fallback profile duplicate: %v", err)
	}

	rows, err := pool.Query(ctx, `
		SELECT job_type, idempotency_key
		FROM jobs
		WHERE idempotency_key LIKE $1
		ORDER BY job_type ASC
	`, "%:"+id)
	if err != nil {
		t.Fatalf("query jobs: %v", err)
	}
	defer rows.Close()

	type row struct {
		jobType string
		key     string
	}
	got := make([]row, 0)
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.jobType, &r.key); err != nil {
			t.Fatalf("scan jobs row: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read jobs rows: %v", err)
	}

	if len(got) != 1 {
		t.Fatalf("expected exactly 1 composite derivation job for fallback event, got %d (%+v)", len(got), got)
	}
	if got[0].jobType != jobs.JobTypeDeriveEventBundle {
		t.Fatalf("unexpected job type: got %q want %q", got[0].jobType, jobs.JobTypeDeriveEventBundle)
	}
	wantKey := jobs.JobTypeDeriveEventBundle + ":" + id
	if got[0].key != wantKey {
		t.Fatalf("unexpected idempotency key: got %q want %q", got[0].key, wantKey)
	}

	var projected bool
	if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM profiles_latest WHERE pubkey=$1)", pp.Pubkey).
		Scan(&projected); err != nil || projected {
		t.Fatalf("profile projection was written outside derivation: projected=%t, err=%v", projected, err)
	}
	profile, err := s.GetProfileByPubkey(ctx, pp.Pubkey)
	if err != nil || profile.MetadataEventID != id {
		t.Fatalf("the canonical profile must be readable before derivation: event=%q, err=%v", profile.MetadataEventID, err)
	}
	stored, err := s.GetEventRawByID(ctx, id)
	if err != nil || !nostr.ParseAndValidate(stored, nostr.Options{}).Valid() {
		t.Fatalf("stored profile failed signed validation: %v", err)
	}
	var same bool
	if err := pool.QueryRow(ctx, "SELECT $1::jsonb = $2::jsonb", stored, raw).Scan(&same); err != nil || !same {
		t.Fatalf("stored profile changed signed fields or extensions: %v", err)
	}
	var relay string
	var seen time.Time
	if err := pool.QueryRow(ctx, "SELECT relay_url,seen_at FROM event_relays WHERE event_id=$1 AND is_first_seen", id).
		Scan(&relay, &seen); err != nil || relay != "wss://one.example" || !seen.Equal(earliest) {
		t.Fatalf("first observation relay=%q time=%v err=%v", relay, seen, err)
	}
	var sightings int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM event_relays WHERE event_id=$1", id).
		Scan(&sightings); err != nil || sightings != 2 {
		t.Fatalf("expected two exact relay sightings, got %d: %v", sightings, err)
	}
}
