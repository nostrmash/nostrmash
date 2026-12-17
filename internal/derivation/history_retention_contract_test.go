package derivation_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func signedHistoryEvent(t *testing.T, key *btcec.PrivateKey, kind int, authored, seen time.Time, content string) model.Event {
	t.Helper()
	pubkey := hex.EncodeToString(schnorr.SerializePubKey(key.PubKey()))
	tags := [][]string{{"client", "history-fixture"}}
	unsigned, err := json.Marshal([]any{0, pubkey, authored.Unix(), kind, tags, content})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(unsigned)
	sig, err := schnorr.Sign(key, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	id, signature := hex.EncodeToString(digest[:]), hex.EncodeToString(sig.Serialize())
	payload, err := json.Marshal(map[string]any{"id": id, "pubkey": pubkey, "created_at": authored.Unix(),
		"kind": kind, "tags": tags, "content": content, "sig": signature})
	if err != nil {
		t.Fatal(err)
	}
	if result := nostr.ParseAndValidate(payload, nostr.Options{}); !result.Valid() {
		t.Fatalf("fixture signature: %v", result.Err)
	}
	return model.Event{ID: id, Pubkey: pubkey, CreatedAt: authored.Unix(),
		Kind: kind, Sig: signature, Content: content, RawJSON: payload, FirstSeenAt: seen, InsertedAt: seen}
}

// Compare the carried counters with a set of exact signed contributions. The
// extra count after orphan pruning documents an existing difference. An
// approved change to that historical contract should eliminate the difference.
func TestSupersededSignedReplayAfterClaimExpiry(t *testing.T) {
	t.Run("current_policy", func(t *testing.T) { testSupersededSignedReplay(t, false) })
	t.Run("counter_receipt_horizon", func(t *testing.T) { testSupersededSignedReplay(t, true) })
}

func testSupersededSignedReplay(t *testing.T, keepCounterReceipts bool) {
	t.Helper()
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "history-test")
	h := derivation.NewHandlers(pool)
	s := store.NewPostgresStore(pool)
	now := time.Now().UTC()
	day := now.Truncate(24*time.Hour).AddDate(0, 0, -2)
	key, _ := btcec.PrivKeyFromBytes([]byte{1})
	loser := signedHistoryEvent(t, key, 0, day.Add(time.Hour), day.Add(time.Hour), `{"name":"old"}`)
	winner := signedHistoryEvent(t, key, 0, day.Add(2*time.Hour), day.Add(2*time.Hour), `{"name":"new"}`)
	exactIDs := make(map[string]bool)
	project := func(event model.Event) {
		t.Helper()
		if err := insertEvents(t, ctx, s, event); err != nil {
			t.Fatal(err)
		}
		if err := h.UpdateReplaceableState(ctx, event.ID); err != nil {
			t.Fatal(err)
		}
		if err := h.ProjectEventAttributes(ctx, event.ID); err != nil {
			t.Fatal(err)
		}
		// The small fixture invokes only the two derivation steps under
		// inspection. Acknowledge their enclosing bundle before retention.
		if _, err := pool.Exec(ctx, `UPDATE jobs SET status='succeeded', updated_at=$2
		    WHERE idempotency_key='derive_event_bundle:' || $1`, event.ID, now.Add(-7*time.Hour)); err != nil {
			t.Fatal(err)
		}
		exactIDs[event.ID] = true
	}
	check := func(extra int) {
		t.Helper()
		var events, authors, client int
		err := pool.QueryRow(ctx, `
			SELECT event_count, unique_authors, (
			    SELECT event_count FROM client_daily c
			    WHERE c.day = k.day AND c.kind = k.kind AND c.client = 'history-fixture'
			)
			FROM kind_activity_daily k WHERE day=$1::date AND kind=0
		`, day.Format(time.DateOnly)).Scan(&events, &authors, &client)
		if want := len(exactIDs) + extra; err != nil || events != want || client != want || authors != 1 {
			t.Fatalf("kind=%d client=%d authors=%d exact IDs=%d extra=%d err=%v",
				events, client, authors, len(exactIDs), extra, err)
		}
	}
	purge := func() {
		t.Helper()
		n, err := s.PurgeSupersededReplaceableEvents(ctx, now.Add(-24*time.Hour), now.AddDate(0, 0, -7), 16)
		if err != nil || n != 1 {
			t.Fatalf("supersession purge removed=%d err=%v", n, err)
		}
		if _, err := jobs.NewQueue(pool).PurgeTerminalJobs(ctx, now.Add(-6*time.Hour), now.AddDate(0, 0, -7), 16); err != nil {
			t.Fatal(err)
		}
	}
	project(loser)
	project(winner)
	project(loser)
	check(0)
	purge()
	check(0)
	project(loser)
	check(0)
	purge()
	// Advance the orphan cutoff in the fixture, preserving the normal SQL
	// requirement for an absent canonical source.
	var n int64
	var more bool
	var err error
	var wantDeleted int64 = 2
	wantExtra := 1
	if keepCounterReceipts {
		n, more, err = s.PruneOrphanedAppliedStatDeltasWithCounterHorizon(ctx, now.Add(time.Hour), now.Add(2*time.Hour), 20)
		wantDeleted, wantExtra = 0, 0
	} else {
		n, more, err = s.PruneOrphanedAppliedStatDeltas(ctx, now.Add(time.Hour), 20)
	}
	if err != nil || more || n != wantDeleted {
		t.Fatalf("orphan sweep removed=%d want=%d more=%t err=%v", n, wantDeleted, more, err)
	}
	late := loser
	late.FirstSeenAt, late.InsertedAt = now, now
	project(late)
	check(wantExtra)
	var winnerID string
	if err := pool.QueryRow(ctx, `SELECT event_id FROM replaceable_state WHERE pubkey=$1 AND kind=0`, loser.Pubkey).
		Scan(&winnerID); err != nil || winnerID != winner.ID {
		t.Fatalf("late loser changed canonical winner: %s %v", winnerID, err)
	}
}

func TestCensusReentryAfterDailyEvidenceExpires(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "history-test")
	s := store.NewPostgresStore(pool)
	h := derivation.NewHandlers(pool)
	now := time.Now().UTC()
	authored := now.AddDate(0, 0, -40)
	key, _ := btcec.PrivKeyFromBytes([]byte{2})
	e := signedHistoryEvent(t, key, 1222, authored, now, "census fixture")
	record := func(want bool) {
		t.Helper()
		inserted, err := s.RecordKindCensus(ctx, e.ID, e.Pubkey, e.Kind, e.CreatedAt)
		if err != nil || inserted != want {
			t.Fatalf("census insert=%t want=%t err=%v", inserted, want, err)
		}
	}
	record(true)
	record(false)
	if err := h.RefreshEcosystemDailyRollup(ctx); err != nil {
		t.Fatal(err)
	}
	record(true)
	record(false)
	var counts, authors int
	if err := pool.QueryRow(ctx, `SELECT event_count,unique_authors FROM kind_activity_daily WHERE day=$1::date AND kind=$2`,
		authored.Format(time.DateOnly), e.Kind).Scan(&counts, &authors); err != nil || counts != 2 || authors != 2 {
		t.Fatalf("durable row events=%d author-days=%d after one signed input in one day: %v", counts, authors, err)
	}
}

func TestDailyRelayMarkerSurvivesIncompleteSightings(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "history-test")
	s := store.NewPostgresStore(pool)
	h := derivation.NewHandlers(pool)
	now := time.Now().UTC()
	yesterday := now.Truncate(24*time.Hour).AddDate(0, 0, -1)
	first := yesterday.AddDate(0, 0, -2)
	key, _ := btcec.PrivKeyFromBytes([]byte{1})
	loser := signedHistoryEvent(t, key, 0, first, first, `{"name":"loser"}`)
	winner := signedHistoryEvent(t, key, 0, first.Add(time.Hour), first.Add(time.Hour), `{"name":"winner"}`)
	if err := insertEvents(t, ctx, s, loser, winner); err != nil {
		t.Fatal(err)
	}
	for _, event := range []model.Event{loser, winner} {
		if err := h.UpdateReplaceableState(ctx, event.ID); err != nil {
			t.Fatal(err)
		}
	}
	const relay = "wss://secondary.example"
	if err := s.InsertEventRelayProvenance(ctx, loser.ID, relay, yesterday.Add(time.Hour), loser.Pubkey); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE jobs SET status='succeeded' WHERE job_type='derive_event_bundle'`); err != nil {
		t.Fatal(err)
	}
	if n, err := s.PurgeSupersededReplaceableEvents(ctx, now.Add(-24*time.Hour), now.AddDate(0, 0, -7), 16); err != nil || n != 1 {
		t.Fatalf("purge removed=%d err=%v", n, err)
	}
	if err := h.RefreshEcosystemDailyRollup(ctx); err != nil {
		t.Fatal(err)
	}
	var completeMarker, reportedRelay bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM ecosystem_daily_rollup WHERE day=$1::date),
		       EXISTS (SELECT 1 FROM relay_propagation_daily WHERE day=$1::date AND relay_url=$2)
	`, yesterday.Format(time.DateOnly), relay).Scan(&completeMarker, &reportedRelay); err != nil || !completeMarker || reportedRelay {
		t.Fatalf("marker=%t missing retained relay=%t err=%v", completeMarker, !reportedRelay, err)
	}
}
