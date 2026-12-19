package main

import (
	"crypto/ed25519"
	"strings"
	"testing"
	"time"
)

func TestSealInventoryRequiresExplicitCompletenessAndSignsAnAuthoritativeEmptySet(t *testing.T) {
	pub, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	i := producerInventory{Owner: "financial", Generation: 1, KeyEpoch: 1, Revision: 2, PolicyDigest: strings.Repeat("a", 64),
		Cutoff: now.Unix(), ValidUntil: now.Add(time.Hour).Unix(), EventIDs: []string{}}
	if _, err := sealInventory(i, private, now); err == nil {
		t.Fatal("unsigned coverage cannot become an authoritative empty inventory")
	}
	i.Coverage, i.EventIDs = "owner_verified_complete", nil
	if _, err := sealInventory(i, private, now); err == nil {
		t.Fatal("an omitted inventory cannot become an authoritative empty inventory")
	}
	i.EventIDs = []string{}
	receipt, err := sealInventory(i, private, now)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := receipt.Attestation.SigningPayload()
	if err != nil || receipt.EventIDs == nil || !ed25519.Verify(pub, payload, receipt.Signature) {
		t.Fatalf("complete empty inventory did not survive protocol verification: %v", err)
	}
	i.EventIDs = []string{strings.Repeat("f", 64), strings.Repeat("a", 64)}
	if _, err := sealInventory(i, private, now); err == nil {
		t.Fatal("out-of-order sources qualified for a signature")
	}
}
