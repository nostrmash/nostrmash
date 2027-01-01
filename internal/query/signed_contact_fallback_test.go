package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type contactFallbackFixture struct {
	local     func() (json.RawMessage, error)
	candidate func(author, id string, createdAt int64) (bool, error)
}

func (f contactFallbackFixture) LocalSignedContactList(context.Context, string) (json.RawMessage, error) {
	return f.local()
}

func (f contactFallbackFixture) RemoteContactCandidateAllowed(_ context.Context, author, id string, createdAt int64) (bool, error) {
	return f.candidate(author, id, createdAt)
}

func (f contactFallbackFixture) ContactVersionDeleted(context.Context, string, string, int64) (bool, error) {
	return false, nil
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
			service.contactListFallback = newSignedContactLookup(func(context.Context, string) (json.RawMessage, error) {
				fetches++
				return tt.remote, nil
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
