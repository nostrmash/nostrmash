package read

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestLocalSignedContactListBeforeProjection(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "signed_contact"), "signed_contact")
	derivationbootstrap.MustMigrate(t, ctx, pool, "test")
	fixture, err := os.ReadFile("../../ingestor/runtime/testdata/contact-crawl-events.json")
	if err != nil {
		t.Fatal(err)
	}
	var data struct{ Synthetic map[string]json.RawMessage }
	if err := json.Unmarshal(fixture, &data); err != nil {
		t.Fatal(err)
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	add := func(key string) *nostr.Event {
		t.Helper()
		raw := data.Synthetic[key]
		parsed := nostr.ParseAndValidate(raw, nostr.Options{})
		if !parsed.Valid() {
			t.Fatal("bad fixture")
		}
		e := parsed.Event
		exec(`INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json)VALUES($1,$2,3,$3,$4,$5,$6)`, e.ID, e.Pubkey, e.CreatedAt, e.Sig, e.Content, raw)
		return e
	}
	s := New(pool)
	guard := func(candidate *nostr.Event, allowed bool) {
		t.Helper()
		value, err := s.RemoteContactCandidateAllowed(ctx, candidate.Pubkey, candidate.ID, candidate.CreatedAt)
		if err != nil || value != allowed {
			t.Fatalf("remote candidate admission = %t, %v, want %t", value, err, allowed)
		}
	}
	prior := add("prior")
	check := func(id string) {
		t.Helper()
		raw, err := s.LocalSignedContactList(ctx, prior.Pubkey)
		if err != nil {
			t.Fatal(err)
		}
		if id == "" && len(raw) == 0 {
			return
		}
		verified := nostr.ParseAndValidate(raw, nostr.Options{})
		if !verified.Valid() || verified.Event.ID != id {
			t.Fatal("wrong signed winner")
		}
	}
	check(prior.ID)
	tie := add("tie")
	check(min(tie.ID, prior.ID))
	empty := add("later")
	check(empty.ID)
	guard(prior, false)
	guard(empty, true)
	exec(`INSERT INTO replaceable_state(pubkey,kind,d_tag,event_id,created_at,derivation_version)
 VALUES($1,3,'',$2,$3,1)`, empty.Pubkey, empty.ID, empty.CreatedAt)
	exec(`INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json) VALUES('deletion',$1,5,1700000005,'fixture','','{}')`, prior.Pubkey)
	exec(`INSERT INTO deletion_events(event_id,deleter_pubkey,target_event_id,created_at,derivation_version)
 VALUES('deletion',$1,$2,1700000005,1)`, prior.Pubkey, empty.ID)
	check(min(tie.ID, prior.ID))
	guard(empty, false)
	winner := tie
	if prior.ID < tie.ID {
		winner = prior
	}
	guard(winner, true)
	if deleted, err := s.ContactVersionDeleted(ctx, empty.Pubkey, empty.ID, empty.CreatedAt); err != nil || !deleted {
		t.Fatalf("known deletion = %t, %v", deleted, err)
	}
	if deleted, err := s.DeletedContactVersions(ctx, empty.Pubkey, []string{prior.ID, empty.ID, tie.ID},
		[]int64{prior.CreatedAt, empty.CreatedAt, tie.CreatedAt}); err != nil || len(deleted) != 1 || deleted[0] != empty.ID {
		t.Fatalf("batched deletion = %v, %v", deleted, err)
	}
	exec(`UPDATE events SET raw_json=jsonb_set(raw_json,'{sig}',to_jsonb($1::text)) WHERE id=$2`, strings.Repeat("0", 128), min(tie.ID, prior.ID))
	if raw, err := s.LocalSignedContactList(ctx, prior.Pubkey); err == nil || raw != nil {
		t.Fatal("invalid winner downgraded")
	}
}
