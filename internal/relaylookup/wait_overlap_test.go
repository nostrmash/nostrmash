package relaylookup

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func waitOverlapSnapshot(t *testing.T) map[string]int {
	t.Helper()
	w := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	parser := expfmt.NewTextParser(model.LegacyValidation)
	s, err := parser.TextToMetricFamilies(w.Body)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int{}
	for _, name := range []string{"direct_slot_wait_seconds", "direct_wait_overlap_total"} {
		for _, m := range s["nostrmash_lookup_fallback_"+name].GetMetric() {
			labels := map[string]string{}
			for _, label := range m.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			key := labels["entity"] + "/" + labels["result"]
			if name == "direct_slot_wait_seconds" {
				out[key] = int(m.GetHistogram().GetSampleCount())
				continue
			}
			if len(labels) != 3 || labels["optional"] == "" {
				t.Fatal("unexpected overlap labels")
			}
			out[key+"/"+labels["optional"]] = int(m.GetCounter().GetValue())
		}
	}
	return out
}

func TestDirectWaitOptionalOverlap(t *testing.T) {
	before := waitOverlapSnapshot(t)
	synctest.Test(t, func(t *testing.T) {
		c := NewSplitClient(Config{Bounded: true, LookupSlots: 2})
		if cap(c.optionalSlots) != 1 || cap(c.lookupSlots) != 2 || cap(c.directWaiters) != 2 {
			t.Fatal("check overlap invariants")
		}
		event := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackNoteSummary, "browser")
		profile := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileSummary, "browser")
		take := func(ctx context.Context) func() {
			release, err := c.reserveLookup(ctx, "event")
			if err != nil {
				t.Fatal(err)
			}
			return release
		}
		optional := take(readmodel.WithNoteSummaryEnrichment(event))
		release := take(event)
		busy := func() {
			t.Helper()
			if _, err := c.reserveLookup(profile, "profile"); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
				t.Fatalf("expected refusal, got %v", err)
			}
		}
		busy()
		wait := func(ctx context.Context) <-chan error {
			result := make(chan error, 1)
			go func() {
				done, err := c.reserveLookup(ctx, "event")
				if err == nil {
					done()
				}
				result <- err
			}()
			synctest.Wait()
			return result
		}
		cancelCtx, cancel := context.WithCancel(event)
		canceled := wait(cancelCtx)
		admitted := wait(event)
		if len(c.directWaiters) != 2 {
			t.Fatal("expected both wait positions in use")
		}
		busy()
		cancel()
		if err := <-canceled; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		release()
		if err := <-admitted; err != nil {
			t.Fatal(err)
		}
		release = take(event)
		changed := wait(event)
		optional()
		if err := <-changed; err != nil {
			t.Fatal(err)
		}
		other := take(event)
		// Optional work that fails to acquire a shared slot must not be marked active.
		if _, err := c.reserveLookup(readmodel.WithNoteSummaryEnrichment(event), "event"); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
			t.Fatal(err)
		}
		start := time.Now()
		busy()
		if time.Since(start) != directLookupSlotWait {
			t.Fatal("wait bound changed")
		}
		other()
		release()
		if len(c.optionalSlots)+len(c.directWaiters)+len(c.lookupSlots) != 0 || c.optionalEpoch.Load() != 2 {
			t.Fatal("unexpected occupation")
		}
	})
	after := waitOverlapSnapshot(t)
	want := map[string]int{
		"event/admitted": 2, "event/admitted/held": 1, "event/admitted/changed": 1,
		"event/canceled": 1, "event/canceled/held": 1,
		"profile/wait_expired": 2, "profile/wait_expired/held": 1, "profile/wait_expired/none": 1,
		"profile/queue_full": 1, "profile/queue_full/held": 1,
	}
	for k, n := range after {
		if got := n - before[k]; got != want[k] {
			t.Errorf("%s increment %d want %d", k, got, want[k])
		}
		delete(want, k)
	}
	if len(want) != 0 {
		t.Errorf("missing observations %v", want)
	}
}
