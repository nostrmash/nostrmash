package appapi

import (
	"context"
	"encoding/json"
	"errors"
	"hash/maphash"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func testReturns(t *testing.T, limit int) (*returnCohort, *time.Time, map[string]int) {
	t.Helper()
	c, err := newReturnCohort(limit, 1)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	c.now = func() time.Time { return now }
	totals := map[string]int{}
	c.record = func(lane, result, age string, size int) { totals[result]++ }
	return c, &now, totals
}

func TestReturnWindow(t *testing.T) {
	c, now, count := testReturns(t, 2)
	proof := strings.Repeat("a", 64)
	add := func(id string) { c.enroll(id, "primary_note", proof, 1, 0, 500) }
	add("first")
	earlier := *now
	*now = now.Add(time.Hour)
	add("second")
	add("first")
	add("third")
	if _, _, ok := c.take("second", earlier); ok {
		t.Fatal("pre-acknowledgment overlap")
	}
	if count["enrolled"] != 3 || count["evicted"] != 1 {
		t.Fatal(count)
	}
	*now = now.Add(48 * time.Hour)
	if _, _, ok := c.take("second", *now); ok || count["no_return"] != 2 {
		t.Fatal(count)
	}
	add("fourth")
	*now = now.Add(time.Second)
	node := c.order.Front()
	entry := node.Value.(returnEntry)
	if strings.Contains(string(entry.proof), proof) {
		t.Fatal("unsealed proof")
	}
	// Force the lookup key to collide without changing the authentication input.
	delete(c.entries, entry.key)
	entry.key = maphash.String(c.seed, "unrelated")
	node.Value = entry
	c.entries[entry.key] = node
	if _, _, ok := c.take("unrelated", *now); ok || count["collision"] != 1 {
		t.Fatal(count)
	}
	add("last")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c.sweep(ctx)
	if len(c.entries) != 0 || count["shutdown"] != 1 {
		t.Fatal(count)
	}
	fresh, _, _ := testReturns(t, 2)
	if _, _, ok := fresh.take("last", now.Add(time.Second)); ok {
		t.Fatal("sample crossed process boundary")
	}
}

func TestReturnOnlyOnce(t *testing.T) {
	c, now, _ := testReturns(t, 4)
	c.enroll("id", "primary_note", strings.Repeat("a", 64), 1, 0, 300)
	*now = now.Add(time.Second)
	var seen atomic.Int64
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			if _, _, ok := c.take("id", *now); ok {
				seen.Add(1)
			}
		})
	}
	wg.Wait()
	if seen.Load() != 1 {
		t.Fatal(seen.Load())
	}
}

func TestReturnPolicyAndLateReceipt(t *testing.T) {
	for _, result := range []string{"eligible_local_hit", "eligible_local_miss", "expired", "outside_retention", "withheld_or_unproven", "eligibility_unknown", "local_error"} {
		t.Run(result, func(t *testing.T) {
			c, now, count := testReturns(t, 4)
			*now = now.Add(-time.Minute)
			e := newNoteLookupEvidence(nil)
			e.returns = c
			e.frontier = func(context.Context) (int64, error) {
				if result == "outside_retention" {
					return 5, nil
				}
				if result == "eligibility_unknown" {
					return 0, context.DeadlineExceeded
				}
				return 0, nil
			}
			id := strings.Repeat("1", 64)
			author := strings.Repeat("2", 64)
			e.reader = noteVisibilityCheck(func(_ context.Context, notes []store.GuardedNoteSource) (map[string]bool, error) {
				if notes[0].Pubkey != author || notes[0].ID != id {
					t.Fatal("wrong visibility evidence")
				}
				return map[string]bool{id: result != "withheld_or_unproven"}, nil
			})
			tags := [][]string{}
			if result == "expired" {
				tags = [][]string{{"expiration", "4"}}
			}
			raw, err := json.Marshal(map[string]any{"id": id, "pubkey": author, "kind": 1, "created_at": 2, "tags": tags})
			if err != nil {
				t.Fatal(err)
			}
			r := noteRecovery{evidence: e}
			inserted := false
			r.write = func(context.Context, string, []readmodel.RelayEventObservation) (hydration.NoteAdmission, error) {
				return hydration.NoteAdmission{Inserted: inserted, Present: inserted}, context.DeadlineExceeded
			}
			ctx := readmodel.WithAdmissionWorkload(t.Context(), readmodel.AdmissionDeferredNote)
			receipts := []readmodel.RelayEventObservation{{RawJSON: raw}}
			_, _ = r.persist(ctx, id, receipts)
			if len(c.entries) != 0 {
				t.Fatal("unknown commit counted")
			}
			inserted = true
			_, _ = r.persist(ctx, id, receipts)
			if count["enrolled"] != 1 {
				t.Fatal("lost acknowledged insertion before follow-up error")
			}
			caller := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackNoteSummary, "browser")
			var readErr error
			if result == "eligible_local_miss" {
				readErr = readmodel.ErrNotFound
			}
			if result == "local_error" {
				readErr = errors.New("reader")
			}
			e.localRead(caller, id, readErr)
			e.localRead(caller, id, nil)
			if count[result] != 1 || len(c.entries) != 0 {
				t.Fatal(count)
			}
		})
	}
}
