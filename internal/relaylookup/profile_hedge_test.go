package relaylookup

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/gorilla/websocket"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestProfileHedgeUsesTheThirdRelayOnlyForUnresolvedProfiles(t *testing.T) {
	for _, situation := range []string{"fresh", "old", "missing", "slow"} {
		t.Run(situation, func(t *testing.T) {
			key, err := btcec.NewPrivateKey()
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			primaryAge := time.Minute
			if situation == "old" {
				primaryAge = 2 * profileRefreshMetadataAge
			}
			primary := buildSignedKind0Event(t, key, now.Add(-primaryAge).Unix(), `{"name":"first"}`)
			latest := buildSignedKind0Event(t, key, now.Unix(), `{"name":"third"}`)
			pubkey := latest["pubkey"].(string)
			firstRead := make(chan struct{})
			lead := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
				close(firstRead)
				if situation == "slow" {
					_, _, _ = conn.ReadMessage()
					return
				}
				if situation != "missing" {
					_ = conn.WriteJSON([]any{"EVENT", sub, primary})
				}
				_ = conn.WriteJSON([]any{"EOSE", sub})
			})
			second := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
				_ = conn.WriteJSON([]any{"EOSE", sub})
			})
			spareReads := make(chan time.Time, 1)
			spare := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
				spareReads <- time.Now()
				_ = conn.WriteJSON([]any{"EVENT", sub, latest})
				_ = conn.WriteJSON([]any{"EOSE", sub})
			})
			client := NewSplitClient(Config{
				ProfileURLs: []string{lead, second, spare},
				Timeout:     time.Second, Bounded: true, ProfileHedge: true,
			})
			started := time.Now()
			found, err := client.FetchProfilesByPubkeys(t.Context(), []string{pubkey})
			if err != nil || len(client.lookupSlots) != 0 {
				t.Fatalf("lookup did not finish and release its slot: %v", err)
			}
			<-firstRead
			if situation == "fresh" {
				if found[pubkey].MetadataEventID != primary["id"] || len(spareReads) != 0 {
					t.Fatalf("fresh primary should satisfy the lookup without a hedge: %v", found)
				}
				return
			}
			if found[pubkey].MetadataEventID != latest["id"] || len(spareReads) != 1 {
				t.Fatalf("hedge did not recover the latest metadata: %v", found)
			}
			if sent := <-spareReads; situation == "slow" && sent.Sub(started) < profileHedgeDelay {
				t.Fatalf("hedge was sent before the delay: %s", sent.Sub(started))
			}
		})
	}
}

func TestProfileHedgeSharesOriginalDeadlineAndLeavesMissUncertain(t *testing.T) {
	responder := func(conn *websocket.Conn, _ string, _ []string) { _, _, _ = conn.ReadMessage() }
	relays := []string{
		profileLookupRelay(t, responder), profileLookupRelay(t, responder), profileLookupRelay(t, responder),
	}
	client := NewSplitClient(Config{
		ProfileURLs: relays, Timeout: 500 * time.Millisecond, Bounded: true, ProfileHedge: true,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 650*time.Millisecond)
	defer cancel()
	ctx = readmodel.WithDirectLookup(ctx, readmodel.FallbackProfileByPubkey, "http_client")
	key := strings.Repeat("a", 64)
	result, err := client.FetchProfilesByPubkeys(ctx, []string{key})
	if len(result) != 0 || err == nil || ctx.Err() != nil {
		t.Fatalf("expected the original deadline to finish an inconclusive lookup: %v, %v (caller %v)", result, err, ctx.Err())
	}
	if len(client.lookupSlots) != 0 {
		t.Fatal("hedge held capacity after the lookup deadline")
	}
}
