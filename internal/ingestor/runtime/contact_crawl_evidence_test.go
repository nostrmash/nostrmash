package runtime

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/nostr"
)

type contactCrawlEvidence struct {
	PublicEmpty struct {
		Relay string          `json:"relay"`
		Event json.RawMessage `json:"event"`
	} `json:"public_empty"`
	Synthetic struct {
		Prior  json.RawMessage `json:"prior"`
		Tie    json.RawMessage `json:"tie"`
		Later  json.RawMessage `json:"later"`
		Target string          `json:"target"`
	} `json:"synthetic"`
}

func loadContactCrawlEvidence(t *testing.T) contactCrawlEvidence {
	t.Helper()
	raw, err := os.ReadFile("testdata/contact-crawl-events.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture contactCrawlEvidence
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

func TestContactCrawlEvidenceSignaturesAndListVersions(t *testing.T) {
	fixture := loadContactCrawlEvidence(t)
	empty := nostr.ParseAndValidate(fixture.PublicEmpty.Event, nostr.Options{})
	if !empty.Valid() || empty.Event.Kind != 3 || len(empty.Event.Tags) != 0 || empty.Event.ID != "0f9a4020e975e464dfe2d8144bf0ebb830f5a4342eacb3514bd44943221672bb" {
		t.Fatalf("public signed empty list from %s failed verification: %v", fixture.PublicEmpty.Relay, empty.Err)
	}

	prior := nostr.ParseAndValidate(fixture.Synthetic.Prior, nostr.Options{})
	tie := nostr.ParseAndValidate(fixture.Synthetic.Tie, nostr.Options{})
	later := nostr.ParseAndValidate(fixture.Synthetic.Later, nostr.Options{})
	if !prior.Valid() || !tie.Valid() || !later.Valid() {
		t.Fatalf("fixture validation: prior=%v tie=%v later=%v", prior.Err, tie.Err, later.Err)
	}
	if prior.Event.Pubkey != tie.Event.Pubkey || prior.Event.Pubkey != later.Event.Pubkey ||
		prior.Event.CreatedAt != tie.Event.CreatedAt || prior.Event.ID == tie.Event.ID ||
		later.Event.CreatedAt <= prior.Event.CreatedAt {
		t.Fatal("fixture no longer models conflicting versions of the same coordinate")
	}
	if !strings.Contains(string(fixture.Synthetic.Prior), fixture.Synthetic.Target) || len(later.Event.Tags) != 0 {
		t.Fatal("fixture no longer models a follow followed by an empty list")
	}
}
