package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type contactFallbackFixture struct {
	local     func() (json.RawMessage, error)
	candidate func(author, id string, createdAt int64) (bool, error)
	deleted   func(id string) (bool, error)
}

func (f contactFallbackFixture) LocalSignedContactList(context.Context, string) (json.RawMessage, error) {
	return f.local()
}

func (f contactFallbackFixture) RemoteContactCandidateAllowed(_ context.Context, author, id string, createdAt int64) (bool, error) {
	return f.candidate(author, id, createdAt)
}

func (f contactFallbackFixture) ContactVersionDeleted(_ context.Context, _, id string, _ int64) (bool, error) {
	if f.deleted == nil {
		return false, nil
	}
	return f.deleted(id)
}

func (f contactFallbackFixture) DeletedContactVersions(ctx context.Context, author string, ids []string, createdAt []int64) ([]string, error) {
	var deleted []string
	for i, id := range ids {
		ok, err := f.ContactVersionDeleted(ctx, author, id, createdAt[i])
		if err != nil {
			return nil, err
		}
		if ok {
			deleted = append(deleted, id)
		}
	}
	return deleted, nil
}

func TestSignedContactListFallback(t *testing.T) {
	raw, err := os.ReadFile("../ingestor/runtime/testdata/contact-crawl-events.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct{ Synthetic map[string]json.RawMessage }
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	remote := nostr.ValidateContactList(fixture.Synthetic["later"], nostr.Options{})
	local := nostr.ValidateContactList(fixture.Synthetic["prior"], nostr.Options{})
	if !remote.Valid() || !local.Valid() {
		t.Fatal("invalid contact fixtures")
	}
	tests := []struct {
		name      string
		localAt   int
		localRaw  json.RawMessage
		remote    json.RawMessage
		allow     bool
		want      []byte
		wantFetch bool
		wantErr   error
	}{
		{name: "local first", localAt: 1, allow: true, want: local.RawJSON},
		{name: "local blocked by known version", localAt: 1, wantErr: readmodel.ErrFallbackLookupIncomplete},
		{name: "older local during fetch", localAt: 2, remote: remote.RawJSON, allow: true, want: remote.RawJSON, wantFetch: true},
		{name: "newer local during fetch", localAt: 2, localRaw: remote.RawJSON, remote: local.RawJSON, allow: true, want: remote.RawJSON, wantFetch: true},
		{name: "signed empty delivered", remote: remote.RawJSON, allow: true, want: remote.RawJSON, wantFetch: true},
		{name: "complete missing stays missing", allow: true, wantFetch: true},
		{name: "locally rejected candidate", remote: remote.RawJSON, wantFetch: true, wantErr: readmodel.ErrFallbackLookupIncomplete},
		{name: "corrupt remote response", remote: json.RawMessage("{}"), wantFetch: true, wantErr: readmodel.ErrFallbackLookupIncomplete},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls, fetches int
			var service Service
			service.capabilities.replaceable.contact = contactFallbackFixture{
				local: func() (json.RawMessage, error) {
					calls++
					if calls == tt.localAt {
						if tt.localRaw != nil {
							return tt.localRaw, nil
						}
						return local.RawJSON, nil
					}
					return nil, nil
				},
				candidate: func(author, id string, createdAt int64) (bool, error) {
					expected := nostr.ValidateContactList(tt.want, nostr.Options{})
					if author != remote.Event.Pubkey || (expected.Valid() && (id != expected.Event.ID || createdAt != expected.Event.CreatedAt)) {
						t.Fatal("winner guard did not receive the exact signed candidate")
					}
					return tt.allow, nil
				},
			}
			service.contactListFallback = newSignedContactLookup(func(context.Context, string) ([]json.RawMessage, error) {
				fetches++
				if tt.remote == nil {
					return nil, nil
				}
				return []json.RawMessage{tt.remote}, nil
			})
			ret, _, err := service.SignedContactList(t.Context(), remote.Event.Pubkey)
			if !errors.Is(err, tt.wantErr) || (fetches == 1) != tt.wantFetch {
				t.Fatalf("unexpected lookup outcome: fetches %d, error %v", fetches, err)
			}
			if tt.want == nil {
				if len(ret) != 0 {
					t.Fatal("missing or unavailable list was emitted")
				}
			} else if len(ret) != 1 || !bytes.Equal(ret[0], tt.want) {
				t.Fatal("original signed list changed")
			}
		})
	}
}

func TestSignedContactFallbackRetainsFanoutVersionsAfterDeletion(t *testing.T) {
	raw, err := os.ReadFile("../ingestor/runtime/testdata/contact-crawl-events.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct{ Synthetic map[string]json.RawMessage }
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	latest := nostr.ValidateContactList(fixture.Synthetic["later"], nostr.Options{})
	middle := nostr.ValidateContactList(fixture.Synthetic["tie"], nostr.Options{})
	older := nostr.ValidateContactList(fixture.Synthetic["prior"], nostr.Options{})
	if !latest.Valid() || !middle.Valid() || !older.Valid() {
		t.Fatal("invalid contact fixtures")
	}
	if contactVersion(older.Event).newerThan(contactVersion(middle.Event)) {
		older, middle = middle, older
	}
	author := latest.Event.Pubkey
	for _, observation := range []struct {
		name   string
		frames []json.RawMessage
		err    error
	}{
		{"complete", []json.RawMessage{middle.RawJSON, latest.RawJSON, middle.RawJSON}, nil},
		{"partial", []json.RawMessage{latest.RawJSON, middle.RawJSON, middle.RawJSON}, readmodel.ErrFallbackLookupIncomplete},
	} {
		t.Run(observation.name, func(t *testing.T) {
			var local json.RawMessage
			var deleted bool
			var service Service
			service.capabilities.replaceable.contact = contactFallbackFixture{
				local:     func() (json.RawMessage, error) { return local, nil },
				candidate: func(string, string, int64) (bool, error) { return true, nil },
				deleted:   func(id string) (bool, error) { return deleted && id == latest.Event.ID, nil },
			}
			service.contactListFallback = newSignedContactLookup(func(context.Context, string) ([]json.RawMessage, error) {
				return observation.frames, observation.err
			})
			check := func(expected []byte, expectedErr error) {
				t.Helper()
				out, _, err := service.SignedContactList(t.Context(), author)
				if !errors.Is(err, expectedErr) {
					t.Fatalf("signed result error = %v, want %v", err, expectedErr)
				}
				if expected == nil && len(out) != 0 || expected != nil && (len(out) != 1 || !bytes.Equal(out[0], expected)) {
					t.Fatal("unexpected signed result")
				}
			}
			var expected []byte
			if observation.err == nil {
				expected = latest.RawJSON
			}
			check(expected, observation.err)
			if service.contactListFallback.versionCount != 2 {
				t.Fatal("expected exactly two distinct verified versions from one observation")
			}
			deleted = true
			local = older.RawJSON
			check(nil, readmodel.ErrFallbackLookupIncomplete)
			local = middle.RawJSON
			check(middle.RawJSON, nil)
		})
	}
}

func TestSignedContactFallbackRetainsVersionWhenDeletionCheckFails(t *testing.T) {
	raw, err := os.ReadFile("../ingestor/runtime/testdata/contact-crawl-events.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct{ Synthetic map[string]json.RawMessage }
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	latest := nostr.ValidateContactList(fixture.Synthetic["later"], nostr.Options{})
	older := nostr.ValidateContactList(fixture.Synthetic["prior"], nostr.Options{})
	if !latest.Valid() || !older.Valid() {
		t.Fatal("invalid contact fixtures")
	}
	var reads, deletionChecks int
	var deleted bool
	var service Service
	service.capabilities.replaceable.contact = contactFallbackFixture{
		local: func() (json.RawMessage, error) {
			reads++
			if reads == 1 {
				return nil, nil
			}
			return older.RawJSON, nil
		},
		candidate: func(string, string, int64) (bool, error) { return true, nil },
		deleted: func(id string) (bool, error) {
			deletionChecks++
			if id != latest.Event.ID {
				t.Errorf("checked deletion of %q, want %q", id, latest.Event.ID)
			}
			if deletionChecks == 1 {
				return false, errors.New("temporary database failure")
			}
			return deleted, nil
		},
	}
	service.contactListFallback = newSignedContactLookup(func(context.Context, string) ([]json.RawMessage, error) {
		return []json.RawMessage{latest.RawJSON}, nil
	})

	for range 2 {
		out, remote, err := service.SignedContactList(t.Context(), latest.Event.Pubkey)
		if len(out) != 0 || remote || !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
			t.Fatalf("returned an older list despite unresolved evidence: len %d, remote %v, error %v", len(out), remote, err)
		}
	}
	deleted = true
	out, remote, err := service.SignedContactList(t.Context(), latest.Event.Pubkey)
	if len(out) != 1 || !bytes.Equal(out[0], older.RawJSON) || remote || err != nil {
		t.Fatalf("did not release floor after confirmed deletion: len %d, remote %v, error %v", len(out), remote, err)
	}
}

func TestSignedContactChecksCandidateAfterClearingDeletedBlocker(t *testing.T) {
	raw, err := os.ReadFile("../ingestor/runtime/testdata/contact-crawl-events.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct{ Synthetic map[string]json.RawMessage }
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	latest := nostr.ValidateContactList(fixture.Synthetic["later"], nostr.Options{})
	older := nostr.ValidateContactList(fixture.Synthetic["prior"], nostr.Options{})
	if !latest.Valid() || !older.Valid() {
		t.Fatal("invalid contact fixtures")
	}
	lookup := &signedContactLookup{versions: make(map[string][]signedContactVersion)}
	author := latest.Event.Pubkey
	if err := lookup.retainVersionLocked(author, contactVersion(latest.Event), time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	coordinateDeleted := false
	guard := contactFallbackFixture{
		candidate: func(string, string, int64) (bool, error) { return !coordinateDeleted, nil },
		deleted: func(id string) (bool, error) {
			if id != latest.Event.ID {
				t.Fatalf("checked unrelated observation %q", id)
			}
			coordinateDeleted = true
			return true, nil
		},
	}
	if result, err := lookup.checkObservedContact(t.Context(), guard, author, older, true); len(result) != 0 ||
		!errors.Is(err, readmodel.ErrFallbackLookupIncomplete) || !coordinateDeleted {
		t.Fatalf("a candidate covered by the same coordinate deletion was delivered: %v", err)
	}
}
