// crawl-refresh-preflight checks one read-only selector result against the
// reviewed relay. It has no database credentials or dispatch authority.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

const relay = "wss://relay.primal.net"

// This preflight issues a legacy one-author pilot permit. Its wire budget
// is independent of the autonomous kind-3 worker's processing envelope.
const maxPilotSignedBytes = 24 << 10

type selection struct {
	Candidate *struct {
		Pubkey  string          `json:"pubkey"`
		EventID string          `json:"event_id"`
		Created int64           `json:"created_at"`
		Raw     json.RawMessage `json:"raw_json"`
		Edges   int             `json:"predecessor_edges"`
	} `json:"candidate"`
}

func choose(predecessor *nostr.Event, page backfill.PageResult) (*nostr.Event, string) {
	if !page.EOSESeen {
		return nil, "partial"
	}
	var latest *nostr.Event
	var latestBytes int
	for _, wire := range page.Events {
		verified := nostr.ParseAndValidate(wire, nostr.Options{})
		if !verified.Valid() || verified.Event.Kind != 3 || verified.Event.Pubkey != predecessor.Pubkey {
			continue
		}
		event := verified.Event
		if latest == nil || newer(event, latest) {
			latest, latestBytes = event, len(wire)
		}
	}
	if latest == nil {
		return nil, "no_signed_source"
	}
	if !newer(latest, predecessor) {
		return nil, "no_successor"
	}
	attrs := nostr.ParseEventAttributes(latest.ID, latest.Tags)
	targets := contactlist.Targets(latest.Pubkey, latest.Tags)
	if latestBytes > maxPilotSignedBytes || attrs.ExpiresAt != nil || attrs.Bridged() ||
		len(targets) == 0 || len(targets)+len(contactlist.Targets(predecessor.Pubkey, predecessor.Tags)) > 64 {
		return nil, "successor_outside_budget"
	}
	return latest, "qualified"
}

func newer(candidate, previous *nostr.Event) bool {
	return candidate.CreatedAt > previous.CreatedAt ||
		(candidate.CreatedAt == previous.CreatedAt && candidate.ID < previous.ID)
}

func run(input io.Reader, output io.Writer) error {
	var selected selection
	const maxSelection = 32 << 10
	raw, err := io.ReadAll(io.LimitReader(input, maxSelection+1))
	if err != nil || len(raw) > maxSelection {
		return errors.New("invalid bounded selector result")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if err := decoder.Decode(&selected); err != nil {
		return errors.New("invalid bounded selector result")
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("unexpected trailing selector data")
	}
	result := map[string]any{"outcome": "no_candidate", "requests": 0}
	encode := func() error { return json.NewEncoder(output).Encode(result) }
	if selected.Candidate == nil {
		return encode()
	}
	candidate := selected.Candidate
	proof := nostr.ParseAndValidate(candidate.Raw, nostr.Options{})
	if !proof.Valid() || proof.Event.Kind != 3 || proof.Event.Pubkey != candidate.Pubkey ||
		proof.Event.ID != candidate.EventID || proof.Event.CreatedAt != candidate.Created ||
		len(candidate.Raw) > maxPilotSignedBytes ||
		nostr.ParseEventAttributes(proof.Event.ID, proof.Event.Tags).ExpiresAt != nil ||
		candidate.Edges < 1 || candidate.Edges >= 64 ||
		len(contactlist.Targets(candidate.Pubkey, proof.Event.Tags)) != candidate.Edges {
		return errors.New("the local predecessor failed exact signed proof")
	}
	fetcher := backfill.WebsocketFetcher{PublicOnly: true, ConnectTimeout: 3 * time.Second, IdleTimeout: 3 * time.Second}
	page, err := fetcher.FetchBoundedPage(context.Background(), relay,
		[]backfill.PageRequest{{Authors: []string{candidate.Pubkey}, Kinds: []int{3}, Limit: 4}},
		backfill.PageLimits{Timeout: 6 * time.Second, FrameBytes: 96 << 10, TotalBytes: 128 << 10,
			Frames: 8, WireReadBytes: 192 << 10, WireWriteBytes: 16 << 10})
	result["requests"] = 1
	result["response_bytes"] = page.BytesRead
	result["relay"] = relay
	if err != nil {
		result["outcome"] = "partial"
		result["retry_after_seconds"] = int64(page.RetryAfter / time.Second)
		return encode()
	}
	successor, outcome := choose(proof.Event, page)
	result["outcome"] = outcome
	if successor != nil {
		result["author"] = candidate.Pubkey
		result["predecessor_event_id"] = candidate.EventID
		result["candidate_event_id"] = successor.ID
		result["verified_at"] = time.Now().UTC()
	}
	return encode()
}

func main() {
	if err := run(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
