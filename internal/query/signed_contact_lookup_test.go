package query

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestSignedContactLookupSharesObservationAndDrains(t *testing.T) {
	encoded, err := os.ReadFile("../ingestor/runtime/testdata/contact-crawl-events.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct{ Synthetic map[string]json.RawMessage }
	if err := json.Unmarshal(encoded, &fixture); err != nil {
		t.Fatal(err)
	}
	candidate := nostr.ValidateContactList(fixture.Synthetic["later"], nostr.Options{})
	if !candidate.Valid() {
		t.Fatal("invalid contact fixture")
	}
	author := candidate.Event.Pubkey
	started := make(chan struct{})
	unblock := make(chan struct{})
	networkCanceled := make(chan struct{})
	lookup := newSignedContactLookup(func(ctx context.Context, _ string) ([]json.RawMessage, error) {
		close(started)
		select {
		case <-ctx.Done():
			close(networkCanceled)
			return nil, ctx.Err()
		case <-unblock:
			return []json.RawMessage{candidate.RawJSON}, nil
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	leader := make(chan error, 1)
	go func() {
		_, err := lookup.observe(ctx, author, nil)
		leader <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("relay observation did not start")
	}
	if _, err := lookup.observe(t.Context(), "false", nil); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
		t.Fatalf("different author admitted during the active observation: %v", err)
	}
	type result struct {
		raw json.RawMessage
		err error
	}
	follower := make(chan result, 1)
	go func() {
		raw, err := lookup.observe(t.Context(), author, nil)
		follower <- result{raw, err}
	}()
	deadline := time.Now().Add(time.Second)
	for {
		lookup.mu.Lock()
		two := lookup.active != nil && lookup.active.waiters == 2
		lookup.mu.Unlock()
		if two {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("exact-author follower did not join the observation")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-leader; !errors.Is(err, context.Canceled) {
		t.Fatalf("wrong leader cancellation: %v", err)
	}
	close(unblock)
	select {
	case observed := <-follower:
		if observed.err != nil || string(observed.raw) != string(candidate.RawJSON) {
			t.Fatalf("wrong shared observation: %+v", observed)
		}
	case <-networkCanceled:
		t.Fatal("leader canceled the remaining caller's observation")
	case <-time.After(time.Second):
		t.Fatal("follower did not complete")
	}

	abandoned := make(chan struct{})
	abandonStarted := make(chan struct{})
	draining := make(chan struct{})
	lookup = newSignedContactLookup(func(ctx context.Context, _ string) ([]json.RawMessage, error) {
		close(abandonStarted)
		<-ctx.Done()
		close(abandoned)
		<-draining
		return nil, ctx.Err()
	})
	defer close(draining)
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_, err := lookup.observe(ctx, author, nil)
		leader <- err
	}()
	select {
	case <-abandonStarted:
	case <-time.After(time.Second):
		t.Fatal("abandoned observation did not start")
	}
	cancel()
	select {
	case <-abandoned:
	case <-time.After(time.Second):
		t.Fatal("last caller did not cancel relay work")
	}
	if _, err := lookup.observe(t.Context(), author, nil); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
		t.Fatalf("abandoned relay observation was shared: %v", err)
	}
}
