package query

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type contactDeletionFixture struct {
	deleted string
}

func (f contactDeletionFixture) RemoteContactCandidateAllowed(context.Context, string, string, int64) (bool, error) {
	return true, nil
}

func (f contactDeletionFixture) ContactVersionDeleted(_ context.Context, _, id string, _ int64) (bool, error) {
	return id == f.deleted, nil
}

func TestSignedContactVersionRecheckAfterDeletion(t *testing.T) {
	lookup := &signedContactLookup{versions: make(map[string]signedContactVersion)}
	latest := signedContactVersion{id: "latest", createdAt: 3}
	replacement := signedContactVersion{id: "replacement", createdAt: 2}
	older := signedContactVersion{id: "older", createdAt: 1}
	const author = "author"
	if err := lookup.retainVersionLocked(author, latest, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	guard := contactDeletionFixture{}
	if err := lookup.checkVersion(t.Context(), guard, author, replacement, false); !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
		t.Fatalf("known newer version did not fence the replacement: %v", err)
	}
	guard.deleted = latest.id
	if err := lookup.checkVersion(t.Context(), guard, author, replacement, false); err != nil {
		t.Fatalf("deleted version blocked the verified replacement: %v", err)
	}
	if err := lookup.checkVersion(t.Context(), guard, author, older, false); !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
		t.Fatalf("the accepted replacement did not fence an older version: %v", err)
	}
	expired := signedContactVersion{id: "expired", createdAt: 4, expiresAt: time.Now().Unix()}
	if err := lookup.checkVersion(t.Context(), guard, author, expired, false); !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
		t.Fatalf("expired version passed the final fence: %v", err)
	}
}

func TestSignedContactVersionBudgetAdmission(t *testing.T) {
	lookup := newSignedContactLookup(func(context.Context, string) (json.RawMessage, error) {
		t.Error("version budget did not stop relay I/O")
		return nil, nil
	})
	for i := range maxSignedContactVersions {
		lookup.versions[strconv.Itoa(i)] = signedContactVersion{id: "observed", createdAt: 1}
	}
	if _, err := lookup.observe(t.Context(), "untracked", nil); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
		t.Fatalf("unexpected full version budget outcome: %v", err)
	}
}
