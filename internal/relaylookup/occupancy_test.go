package relaylookup

import (
	"errors"
	"math"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func occupancyCounters(t *testing.T) map[string]float64 {
	t.Helper()
	r := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/metrics", nil))
	parser := expfmt.NewTextParser(model.LegacyValidation)
	series, err := parser.TextToMetricFamilies(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, name := range []string{"fallback_slot_seconds_total", "fallback_slot_releases_total", "profile_batch_refusals_total", "fallback_slots_in_use"} {
		for _, m := range series["nostrmash_lookup_"+name].GetMetric() {
			var lane, entity string
			for _, label := range m.GetLabel() {
				switch label.GetName() {
				case "entity":
					entity = label.GetValue()
				case "lane":
					lane = label.GetValue()
				default:
					t.Fatal("unexpected dimension")
				}
			}
			out[name+"/"+entity+"/"+lane] = m.GetCounter().GetValue() + m.GetGauge().GetValue()
		}
	}
	return out
}

func TestOccupiedSecondsAndPreBatchBound(t *testing.T) {
	before := occupancyCounters(t)
	synctest.Test(t, func(t *testing.T) {
		c := NewSplitClient(Config{Bounded: true, LookupSlots: 3, ProfileURLs: []string{"wss://fixture.invalid"}})
		direct := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackNoteSummary, "browser")
		optional := readmodel.WithNoteSummaryEnrichment(direct)
		a, err := c.reserveLookup(direct, "event")
		if err != nil {
			t.Fatal(err)
		}
		b, err := c.reserveLookup(optional, "profile")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.reserveLookup(optional, "profile"); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		b()
		time.Sleep(time.Second)
		a()
		if len(c.lookupSlots) != 0 || len(c.optionalSlots) != 0 {
			t.Fatal("leaked slot")
		}
		c.profiles.batches = cap(c.lookupSlots) + cap(c.directWaiters)
		request := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileSummary, "browser")
		if _, err := c.FetchProfilesByPubkeys(request, []string{strings.Repeat("a", 64), strings.Repeat("b", 64)}); !errors.Is(err, readmodel.ErrFallbackLookupBusy) {
			t.Fatal(err)
		}
		if len(c.profiles.pending) != 0 || len(c.directWaiters) != 0 {
			t.Fatal("refusal created work")
		}
	})
	after := occupancyCounters(t)
	for k, want := range map[string]float64{
		"fallback_slot_releases_total/event/direct":     1,
		"fallback_slot_releases_total/profile/optional": 1,
		"fallback_slot_releases_total/profile/direct":   0,
		"fallback_slot_seconds_total/event/direct":      3,
		"fallback_slot_seconds_total/profile/optional":  2,
		"profile_batch_refusals_total//direct":          1,
		"fallback_slots_in_use//direct":                 0,
		"fallback_slots_in_use//optional":               0,
	} {
		if d := after[k] - before[k]; math.Abs(d-want) > 1e-7 {
			t.Errorf("%s increment %g want %g", k, d, want)
		}
	}
}
