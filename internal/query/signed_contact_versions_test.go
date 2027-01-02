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

func (f contactDeletionFixture) DeletedContactVersions(ctx context.Context, author string, ids []string, createdAt []int64) ([]string, error) {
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

func TestSignedContactVersionRecheckAfterDeletion(t *testing.T) {
	lookup := &signedContactLookup{versions: make(map[string][]signedContactVersion)}
	latest := signedContactVersion{id: "latest", createdAt: 3}
	replacement := signedContactVersion{id: "replacement", createdAt: 2}
	older := signedContactVersion{id: "older", createdAt: 1}
	const author = "author"
	if err := lookup.retainVersionLocked(author, latest, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	if err := lookup.retainVersionLocked(author, replacement, time.Now().Unix()); err != nil {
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
	calls := 0
	lookup := newSignedContactLookup(func(context.Context, string) ([]json.RawMessage, error) {
		calls++
		return nil, nil
	})
	now := time.Now().Unix()
	resident := maxSignedContactVersions - readmodel.MaxContactLookupFrames
	for i := range resident {
		if err := lookup.retainVersionLocked("same-author", signedContactVersion{id: strconv.Itoa(i), createdAt: int64(i)}, now); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := lookup.observe(t.Context(), "untracked", nil); err != nil || calls != 1 {
		t.Fatalf("one available observation was withheld: calls %d, error %v", calls, err)
	}
	if err := lookup.retainVersionLocked("same-author", signedContactVersion{id: "extra"}, now); err != nil {
		t.Fatal(err)
	}
	for _, author := range []string{"same-author", "untracked"} {
		if _, err := lookup.observe(t.Context(), author, nil); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
			t.Fatalf("unexpected full version budget outcome: %v", err)
		}
	}
	if calls != 1 {
		t.Fatal("version budget did not stop relay I/O")
	}
}

type deletedContactPageFixture struct {
	contactDeletionFixture
	pages []int
}

func (f *deletedContactPageFixture) DeletedContactVersions(_ context.Context, _ string, ids []string, _ []int64) ([]string, error) {
	f.pages = append(f.pages, len(ids))
	return ids, nil
}

func TestSignedContactDeletionPageBoundsOneRead(t *testing.T) {
	lookup := &signedContactLookup{versions: make(map[string][]signedContactVersion)}
	candidate := signedContactVersion{id: "candidate", createdAt: 1}
	const author = "author"
	for i := range readmodel.MaxContactLookupFrames + 1 {
		version := signedContactVersion{id: strconv.Itoa(i), createdAt: int64(i) + 2}
		if err := lookup.retainVersionLocked(author, version, time.Now().Unix()); err != nil {
			t.Fatal(err)
		}
	}
	guard := &deletedContactPageFixture{}
	if err := lookup.checkVersion(t.Context(), guard, author, candidate, false); !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
		t.Fatalf("unchecked newer version did not withhold the candidate: %v", err)
	}
	if len(guard.pages) != 1 || guard.pages[0] != readmodel.MaxContactLookupFrames || lookup.versionCount != 1 {
		t.Fatalf("one call must reconcile one bounded page: pages %v, remaining %d", guard.pages, lookup.versionCount)
	}
	if err := lookup.checkVersion(t.Context(), guard, author, candidate, false); err != nil {
		t.Fatalf("candidate remained withheld after verified deletion of all newer observations: %v", err)
	}
}

func TestSignedContactRetainsDisplacedVersionAfterDeletionOrExpiry(t *testing.T) {
	for _, expired := range []bool{false, true} {
		lookup := &signedContactLookup{versions: make(map[string][]signedContactVersion)}
		middle := signedContactVersion{id: "aa", createdAt: 2}
		later := signedContactVersion{id: "latest", createdAt: 3}
		older := signedContactVersion{id: "bb", createdAt: 2}
		if expired {
			later.expiresAt = time.Now().Unix()
		}
		const author = "author"
		initialTime := time.Now().Unix() - 1
		for _, version := range []signedContactVersion{middle, later} {
			if err := lookup.retainVersionLocked(author, version, initialTime); err != nil {
				t.Fatal(err)
			}
		}
		guard := contactDeletionFixture{}
		if !expired {
			guard.deleted = later.id
		}
		for _, candidate := range []signedContactVersion{older, {}} {
			if err := lookup.checkVersion(t.Context(), guard, author, candidate, true); !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
				t.Fatalf("known lower version was lost after latest retirement: expired %v, candidate %q, err %v", expired, candidate.id, err)
			}
		}
		if err := lookup.checkVersion(t.Context(), guard, author, middle, true); err != nil {
			t.Fatalf("matching canonical version unavailable: %v", err)
		}
		if lookup.versionCount != 0 {
			t.Fatalf("confirmed versions still occupy %d slots", lookup.versionCount)
		}
	}
}

type versionCapacityFixture struct {
	contactDeletionFixture
	authors []string
	pages   [][]string
}

func (f *versionCapacityFixture) DeletedContactVersions(_ context.Context, author string, ids []string, _ []int64) ([]string, error) {
	f.authors = append(f.authors, author)
	f.pages = append(f.pages, ids)
	if author == "later" {
		return ids, nil
	}
	if len(f.authors) == 1 {
		return nil, errors.New("deletion evidence unavailable")
	}
	return nil, nil
}

func TestSignedContactVersionBudgetReconcilesAcrossAuthors(t *testing.T) {
	calls := 0
	lookup := newSignedContactLookup(func(context.Context, string) ([]json.RawMessage, error) {
		calls++
		return nil, nil
	})
	now := time.Now().Unix()
	for i := range maxSignedContactVersions {
		author := "later"
		if i <= readmodel.MaxContactLookupFrames {
			author = "first"
		}
		v := signedContactVersion{id: strconv.Itoa(i), createdAt: int64(i)}
		if err := lookup.retainVersionLocked(author, v, now); err != nil {
			t.Fatal(err)
		}
	}
	guard := &versionCapacityFixture{}
	if _, err := lookup.observe(t.Context(), "untracked", guard); !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
		t.Fatalf("failed deletion check: %v", err)
	}
	if lookup.versionCount != maxSignedContactVersions || calls != 0 {
		t.Fatal("failed deletion verification changed capacity or consumed relay I/O")
	}
	if _, err := lookup.observe(t.Context(), "untracked", guard); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
		t.Fatalf("capacity recheck bypassed backoff: %v", err)
	}
	lookup.reconcileAfter = time.Time{}
	if _, err := lookup.observe(t.Context(), "untracked", guard); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
		t.Fatalf("unresolved tail allowed relay I/O: %v", err)
	}
	lookup.reconcileAfter = time.Time{}
	if _, err := lookup.observe(t.Context(), "untracked", guard); err != nil {
		t.Fatalf("verified deletion did not fund a new observation: %v", err)
	}
	if len(guard.authors) != 3 || guard.authors[0] != "first" || guard.authors[1] != "first" || guard.authors[2] != "later" {
		t.Fatalf("reconciliation did not rotate: %v", guard.authors)
	}
	if len(guard.pages[0]) != readmodel.MaxContactLookupFrames || len(guard.pages[1]) != 1 || len(guard.pages[2]) != readmodel.MaxContactLookupFrames {
		t.Fatalf("unexpected page sizes: %d %d %d", len(guard.pages[0]), len(guard.pages[1]), len(guard.pages[2]))
	}
	if calls != 1 || lookup.versionCount != maxSignedContactVersions-readmodel.MaxContactLookupFrames {
		t.Fatalf("network calls %d, retained version count %d", calls, lookup.versionCount)
	}
}
