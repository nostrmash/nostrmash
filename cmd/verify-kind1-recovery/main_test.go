package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

func TestVerifiedRecovery(t *testing.T) {
	key, pub := btcec.PrivKeyFromBytes([]byte("disposable recovery fixture"))
	author := fmt.Sprintf("%x", schnorr.SerializePubKey(pub))
	at := time.Now().UTC().AddDate(0, 0, -101).Truncate(time.Second)
	tags := [][]string{}
	preimage, _ := json.Marshal([]any{0, author, at.Unix(), 1, tags, "aged"})
	sum := sha256.Sum256(preimage)
	id := fmt.Sprintf("%x", sum)
	sig, err := schnorr.Sign(key, sum[:])
	if err != nil {
		t.Fatal(err)
	}
	event := map[string]any{"id": id, "created_at": at.Unix(), "pubkey": author, "kind": 1, "content": "aged", "tags": tags, "sig": fmt.Sprintf("%x", sig.Serialize())}
	line, _ := json.Marshal(event)
	cutoff := at.Add(time.Microsecond)
	page := retention.Kind1ExpiryPage{Generation: 1, Digest: digest, AsOf: cutoff.AddDate(0, 0, 90), Cutoff: cutoff, Scanned: 1, EvidenceReceipts: []int64{1, 2, 3, 4}, PayloadByID: map[string]string{id: fmt.Sprintf("%x", sha256.Sum256(line))}, PayloadBytes: int64(len(line))}
	raw := append(line, '\n')
	if err := verify(page, raw); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{nil, line, append(append([]byte{}, raw...), raw...)} {
		if verify(page, bad) == nil {
			t.Fatal("mismatched backup")
		}
	}
	page.Cutoff = at
	page.AsOf = at.AddDate(0, 0, 90)
	if verify(page, raw) == nil {
		t.Fatal("age equality must fail")
	}
	page.Cutoff = cutoff
	page.AsOf = cutoff.AddDate(0, 0, 90)
	event["sig"] = fmt.Sprintf("%0128d", 0)
	line, _ = json.Marshal(event)
	page.PayloadByID[id] = fmt.Sprintf("%x", sha256.Sum256(line))
	if verify(page, append(line, '\n')) == nil {
		t.Fatal("an invalid signature passed with a matching file checksum")
	}
}
