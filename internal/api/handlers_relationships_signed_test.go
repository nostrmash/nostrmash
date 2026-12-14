package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

type relationshipSignedFixture struct {
	ID        string     `json:"id"`
	Pubkey    string     `json:"pubkey"`
	CreatedAt int64      `json:"created_at"`
	Kind      int        `json:"kind"`
	Content   string     `json:"content"`
	Tags      [][]string `json:"tags"`
	Sig       string     `json:"sig"`
}

func TestFollowEvidenceSignedAcceptedBeforeProjection(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "signed relationship evidence"), "followevidencesigned")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
		t.Fatal(err)
	}
	pgStore := store.NewPostgresStore(pool)
	projector := derivation.NewHandlers(pool)
	ingest, err := live.NewProcessor(nil, pgStore, nostr.Options{})
	if err != nil {
		t.Fatal(err)
	}
	key, _ := btcec.PrivKeyFromBytes([]byte{27})
	author := hex.EncodeToString(schnorr.SerializePubKey(key.PubKey()))
	target, never := strings.Repeat("a", 64), strings.Repeat("b", 64)
	now := time.Now().Add(-1 * time.Hour).Unix()
	signed := func(kind int, offset int64, content string, tags ...[]string) relationshipSignedFixture {
		t.Helper()
		event := relationshipSignedFixture{
			Pubkey: author, CreatedAt: now + offset, Kind: kind, Content: content, Tags: append([][]string{}, tags...),
		}
		raw, err := json.Marshal([]any{0, author, event.CreatedAt, event.Kind, event.Tags, event.Content})
		if err != nil {
			t.Fatal(err)
		}
		hash := sha256.Sum256(raw)
		event.ID = hex.EncodeToString(hash[:])
		sig, err := schnorr.Sign(key, hash[:])
		if err != nil {
			t.Fatal(err)
		}
		event.Sig = hex.EncodeToString(sig.Serialize())
		return event
	}
	accept := func(event relationshipSignedFixture) {
		t.Helper()
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if err := ingest.Handle(ctx, "wss://fixture.example", raw); err != nil {
			t.Fatal(err)
		}
		var accepted bool
		if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM events WHERE id=$1)", event.ID).Scan(&accepted); err != nil || !accepted {
			t.Fatalf("signed event %s was not accepted: %v", event.ID, err)
		}
	}
	derive := func(event relationshipSignedFixture) {
		t.Helper()
		if err := projector.DeriveEventBundle(ctx, event.ID); err != nil {
			t.Fatal(err)
		}
	}
	pair := readmodel.FollowPair{FollowerPubkey: author, FollowedPubkey: target}
	expect := func(status, reason, id string) {
		t.Helper()
		items, err := pgStore.ReadFollowEvidence(ctx, []readmodel.FollowPair{pair})
		if err != nil || len(items) != 1 {
			t.Fatalf("evidence: %+v, %v", items, err)
		}
		item := items[0]
		if item.Status != status || item.Reason != reason || id != "" && (item.SourceEventID == nil || *item.SourceEventID != id) {
			t.Fatalf("evidence = %+v, want %s/%s event %s", item, status, reason, id)
		}
	}
	handlers, err := NewHandlersWithOptions(pgStore, HandlersOptions{RelationshipWitnessToken: "fixture-token"})
	if err != nil {
		t.Fatal(err)
	}
	witnessHandler := handlers.RelationshipWitnessHandler()
	expectWitness := func(status, id, reason string) {
		t.Helper()
		witness := readmodel.FollowWitness{FollowPair: pair, SourceEventID: id, Status: status}
		raw, err := json.Marshal(map[string][]readmodel.FollowWitness{"witnesses": {witness}})
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/relationships/witnesses/revalidate", strings.NewReader(string(raw)))
		req.Header.Set("Authorization", "Bearer fixture-token")
		witnessHandler.ServeHTTP(rec, req)
		var result readmodel.FollowWitnessValidation
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &result) != nil || result.Checked != 1 || result.AsOf.IsZero() {
			t.Fatalf("witness response: %d %s", rec.Code, rec.Body)
		}
		if reason == "" && len(result.Mismatches) != 0 ||
			reason != "" && (len(result.Mismatches) != 1 || result.Mismatches[0].Index != 0 || result.Mismatches[0].Reason != reason) {
			t.Fatalf("witness mismatches = %+v, want %q", result.Mismatches, reason)
		}
	}
	mutualHandler := handlers.MutualCandidateHandler()
	expectMutualPage := func(expectedID, expectedReason, candidateStatus string) {
		t.Helper()
		raw, err := json.Marshal(readmodel.MutualCandidateRequest{OwnerPubkey: author, OwnerEventID: expectedID})
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/relationships/mutual-candidates", strings.NewReader(string(raw)))
		req.Header.Set("Authorization", "Bearer fixture-token")
		mutualHandler.ServeHTTP(rec, req)
		var page readmodel.MutualCandidatePage
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &page) != nil || page.IncompleteReason != expectedReason {
			t.Fatalf("mutual page response: %d %s", rec.Code, rec.Body)
		}
		count := 0
		if candidateStatus != "" {
			count = 1
		}
		if page.Exhausted != (expectedReason == "") || len(page.Candidates) != count ||
			(count > 0 && (page.Candidates[0].FollowerPubkey != target || page.Candidates[0].Status != candidateStatus)) {
			t.Fatalf("unexpected candidate page: %+v", page)
		}
	}
	expect("unknown", "missing_contact_list", "")
	initial := signed(3, 0, "", []string{"p", target})
	accept(initial)
	expect("unknown", "accepted_winner_ahead", initial.ID)
	derive(initial)
	expect("present", "", initial.ID)
	expectWitness("present", initial.ID, "")
	expectMutualPage(initial.ID, "", "unknown")

	empty := signed(3, 1, "")
	accept(empty)
	expect("unknown", "accepted_winner_ahead", empty.ID)
	expectWitness("present", initial.ID, "source_changed")
	expectMutualPage(initial.ID, "owner_changed", "")
	if err := projector.UpdateReplaceableState(ctx, empty.ID); err != nil {
		t.Fatal(err)
	}
	expect("unknown", "winner_conflict", empty.ID)
	derive(empty)
	expect("absent", "", empty.ID)
	expectWitness("absent", empty.ID, "")
	expectMutualPage(empty.ID, "", "")

	added := signed(3, 2, "", []string{"p", target})
	accept(added)
	expect("unknown", "accepted_winner_ahead", added.ID)
	expectWitness("absent", empty.ID, "source_changed")
	derive(added)
	expect("present", "", added.ID)
	// Damage both the projected list and edge. A signed target missing in both
	// projections must not be reported absent.
	if _, err := pool.Exec(ctx, "UPDATE contact_lists_latest SET contacts_json='[]' WHERE pubkey=$1", author); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM follower_edges WHERE follower_pubkey=$1 AND followed_pubkey=$2", author, target); err != nil {
		t.Fatal(err)
	}
	expect("unknown", "projection_inconsistent", added.ID)

	// A target in neither signed nor projected tags must not be reported
	// present just because the indexed edge survived projection drift.
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		VALUES($1,$2,$3,$4,1)`, never, author, added.ID, added.CreatedAt); err != nil {
		t.Fatal(err)
	}
	pair.FollowedPubkey = never
	expect("unknown", "projection_inconsistent", added.ID)
	pair.FollowedPubkey = target

	first, second := signed(3, 3, "", []string{"p", target}), signed(3, 3, "different")
	largerID, smallerID := first, second
	if first.ID < second.ID {
		largerID, smallerID = second, first
	}
	accept(largerID)
	derive(largerID)
	largerStatus, smallerStatus := "absent", "present"
	if len(largerID.Tags) > 0 {
		largerStatus, smallerStatus = "present", "absent"
	}
	expect(largerStatus, "", largerID.ID)
	accept(smallerID)
	expect("unknown", "accepted_winner_ahead", smallerID.ID)
	derive(smallerID)
	expect(smallerStatus, "", smallerID.ID)

	deleteWinner := signed(5, 4, "", []string{"e", smallerID.ID})
	accept(deleteWinner)
	derive(deleteWinner)
	// Restoration of an older winner is separate from recognizing the
	// deletion. Simulate the repair clearing the obsolete pointers before
	// replaying the retained winner.
	expect("unknown", "deleted_winner", largerID.ID)
	if _, err := pool.Exec(ctx, "DELETE FROM replaceable_state WHERE pubkey=$1", author); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM contact_lists_latest WHERE pubkey=$1", author); err != nil {
		t.Fatal(err)
	}
	derive(largerID)
	expect(largerStatus, "", largerID.ID)

	// Loss/corruption of the stored raw tag payload cannot prove absence.
	if _, err := pool.Exec(ctx, "UPDATE events SET raw_json=raw_json - 'tags' WHERE id=$1", largerID.ID); err != nil {
		t.Fatal(err)
	}
	expect("unknown", "raw_contact_list_missing", largerID.ID)

	// Reconcile a production-shaped source with a maximum-width request.
	bigTags := make([][]string, 3000)
	for i := range bigTags {
		bigTags[i] = []string{"p", fmt.Sprintf("%064x", i+1)}
	}
	hubList := signed(3, 5, "", bigTags...)
	accept(hubList)
	derive(hubList)
	batch := make([]readmodel.FollowPair, readmodel.MaxFollowEvidencePairs)
	for i := range batch {
		batch[i] = readmodel.FollowPair{FollowerPubkey: author, FollowedPubkey: bigTags[len(bigTags)-1-i][1]}
	}
	items, err := pgStore.ReadFollowEvidence(ctx, batch)
	if err != nil || len(items) != len(batch) {
		t.Fatalf("maximum batch: %d items, %v", len(items), err)
	}
	for i, item := range items {
		if item.FollowPair != batch[i] || item.Status != "present" || item.SourceEventID == nil || *item.SourceEventID != hubList.ID {
			t.Fatalf("high-degree evidence %d: %+v", i, item)
		}
	}
	// Readers racing an accepted commit may see either snapshot, but never a
	// ready answer sourced from the newer event until projections catch up.
	successor := signed(3, 6, "")
	readStart, readDone := make(chan struct{}), make(chan error, 1)
	go func() {
		close(readStart)
		for range 16 {
			items, err := pgStore.ReadFollowEvidence(ctx, batch)
			if err != nil {
				readDone <- err
				return
			}
			if len(items) != len(batch) {
				readDone <- fmt.Errorf("incomplete concurrent batch")
				return
			}
			for _, item := range items {
				if item.SourceEventID == nil || (item.Status != "present" || *item.SourceEventID != hubList.ID) &&
					(item.Status != "unknown" || item.Reason != "accepted_winner_ahead" || *item.SourceEventID != successor.ID) {
					readDone <- fmt.Errorf("invalid concurrent evidence: %+v", item)
					return
				}
			}
		}
		readDone <- nil
	}()
	<-readStart
	rawSuccessor, err := json.Marshal(successor)
	if err != nil {
		t.Fatal(err)
	}
	acceptErr := ingest.Handle(ctx, "wss://fixture.example", rawSuccessor)
	if readErr := <-readDone; readErr != nil || acceptErr != nil {
		t.Fatalf("concurrent read/accept: %v / %v", readErr, acceptErr)
	}
	pair.FollowedPubkey = batch[0].FollowedPubkey
	expect("unknown", "accepted_winner_ahead", successor.ID)
	derive(successor)
	expect("absent", "", successor.ID)
}
