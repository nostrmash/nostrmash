package appapi

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type cohortProfileWriter struct{ insert bool }

func (w *cohortProfileWriter) PersistFallbackProfile(ctx context.Context, _ readmodel.ObservedProfile) error {
	if w.insert {
		readmodel.ObserveAdmissionInsertion(ctx)
	}
	return nil
}

func TestProfileCohortVersionOrder(t *testing.T) {
	c, now, count := testReturns(t, 4)
	c.versioned = true
	*now = now.Add(-time.Minute)
	writer := &cohortProfileWriter{}
	visible := true
	p := profilePersistence{client: writer, cohort: c, visible: func(context.Context, string, string, int64) (bool, error) { return visible, nil }}
	key := strings.Repeat("a", 64)
	makeProfile := func(version string, created int64) readmodel.ObservedProfile {
		id := strings.Repeat(version, 64)
		raw, err := json.Marshal(map[string]any{"id": id, "pubkey": key, "kind": 0, "created_at": created})
		if err != nil {
			t.Fatal(err)
		}
		return readmodel.ObservedProfile{Profile: readmodel.Profile{Pubkey: key, MetadataEventID: id, MetadataCreatedAt: created}, RelayObservations: []readmodel.RelayEventObservation{{RawJSON: raw}}}
	}
	insert := func(x readmodel.ObservedProfile) {
		if err := p.persistRefresh(t.Context(), x); err != nil {
			t.Fatal(err)
		}
	}
	old := makeProfile("2", 9)
	v := makeProfile("3", 10)
	winner := makeProfile("1", 10)
	insert(v)
	if len(c.entries) != 0 {
		t.Fatal("unconfirmed enrollment")
	}
	writer.insert = true
	insert(v)
	insert(v)
	insert(old)
	insert(winner)
	if count["superseded"] != 1 || count["enrolled"] != 2 {
		t.Fatal(count)
	}
	read := func(profile readmodel.Profile, err error) {
		p.ObserveLocalProfile(readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileSummary, "web"), key, profile, err)
	}
	read(v.Profile, nil)
	read(winner.Profile, nil)
	if count["eligible_stale_version"] != 1 || count["eligible_local_hit"] != 0 {
		t.Fatal(count)
	}
	insert(v)
	read(winner.Profile, nil)
	insert(v)
	read(v.Profile, nil)
	insert(v)
	read(readmodel.Profile{}, readmodel.ErrNotFound)
	visible = false
	insert(v)
	read(v.Profile, nil)
	for _, k := range []string{"eligible_newer_local_hit", "eligible_local_hit", "eligible_local_miss", "withheld_or_unproven"} {
		if count[k] != 1 {
			t.Fatal(k, count)
		}
	}
}
