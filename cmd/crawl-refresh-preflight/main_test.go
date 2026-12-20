package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

func TestChooseRequiresEOSEAndRefusesAnOversizedWinnerWithoutFallingBack(t *testing.T) {
	key, public := btcec.PrivKeyFromBytes([]byte("disposable refresh fixture key"))
	author := hex.EncodeToString(schnorr.SerializePubKey(public))
	tags := [][]string{{"p", strings.Repeat("a", 64)}}
	event := func(at int64, content string) []byte {
		t.Helper()
		wire, err := json.Marshal([]any{0, author, at, 3, tags, content})
		if err != nil {
			t.Fatal(err)
		}
		hash := sha256.Sum256(wire)
		signed, err := schnorr.Sign(key, hash[:])
		if err != nil {
			t.Fatal(err)
		}
		wire, err = json.Marshal(map[string]any{
			"id": hex.EncodeToString(hash[:]), "pubkey": author, "created_at": at,
			"kind": 3, "tags": tags, "content": content, "sig": hex.EncodeToString(signed.Serialize()),
		})
		if err != nil {
			t.Fatal(err)
		}
		return wire
	}
	predecessor := nostr.ParseAndValidate(event(10, "old"), nostr.Options{}).Event
	small, large := event(20, "new"), event(30, strings.Repeat("n", 25<<10))
	for _, tt := range []struct {
		name string
		page backfill.PageResult
		want string
	}{
		{"partial", backfill.PageResult{Events: [][]byte{small}}, "partial"},
		{"successor", backfill.PageResult{EOSESeen: true, Events: [][]byte{small}}, "qualified"},
		{"oversized latest", backfill.PageResult{EOSESeen: true, Events: [][]byte{small, large}}, "successor_outside_budget"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			result, status := choose(predecessor, tt.page)
			if status != tt.want || (result != nil) != (tt.want == "qualified") {
				t.Fatalf("choose status %q with result=%t, want %q", status, result != nil, tt.want)
			}
		})
	}
}

func TestEmptySelectorResultMakesNoRequest(t *testing.T) {
	var out bytes.Buffer
	if err := run(strings.NewReader(`{"candidate":null}`), &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), `"requests":0`) {
		t.Fatalf("unexpected receipt: %s", out.String())
	}
}
