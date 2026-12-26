package hydration

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type ackFixtureTransport struct{ responses []string }

func (f *ackFixtureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r := f.responses[0]
	f.responses = f.responses[1:]
	if r == "lost" {
		return nil, io.ErrUnexpectedEOF
	}
	h := http.Header{}
	h.Set(admissionResultHeader, r)
	return &http.Response{Request: req, StatusCode: 204, Header: h, Body: http.NoBody}, nil
}

func ackCounters(t *testing.T) map[string]float64 {
	t.Helper()
	r := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/metrics", nil))
	parser := expfmt.NewTextParser(model.LegacyValidation)
	data, err := parser.TextToMetricFamilies(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, m := range data["nostrmash_lookup_admission_outcomes_total"].GetMetric() {
		labels := map[string]string{}
		for _, pair := range m.GetLabel() {
			labels[pair.GetName()] = pair.GetValue()
		}
		switch labels["stage"] {
		case "terminal_ack":
			out[labels["result"]] += m.GetCounter().GetValue()
		case "client":
			out["client"] += m.GetCounter().GetValue()
		}
	}
	return out
}

func TestOneTerminalAckPerSubmission(t *testing.T) {
	before := ackCounters(t)
	f := &ackFixtureTransport{[]string{"inserted", "", "", "inserted", "lost", "", "lost", "lost"}}
	client := &ProfileAdmissionClient{client: &http.Client{Transport: f}, slot: make(chan struct{}, 1)}
	submit := func(ctx context.Context, n int) (NoteAdmission, error) {
		observations := make([]readmodel.RelayEventObservation, n)
		for i := range observations {
			observations[i].RawJSON = []byte("{}")
		}
		return client.AdmitFallbackNote(ctx, strings.Repeat("a", 64), observations)
	}
	for _, tc := range []struct {
		n                         int
		present, inserted, failed bool
	}{
		{2, true, true, false}, {1, true, false, false}, {2, true, true, true}, {2, true, false, true}, {1, false, false, true},
	} {
		outcome, err := submit(t.Context(), tc.n)
		if outcome.Present != tc.present || outcome.Inserted != tc.inserted || (err != nil) != tc.failed {
			t.Fatalf("%+v => %+v %v", tc, outcome, err)
		}
	}
	client.slot <- struct{}{}
	_, err := submit(t.Context(), 1)
	if reason, _ := LookupAdmissionFailure(err); reason != "caller_busy" {
		t.Fatal(err)
	}
	if len(f.responses) != 0 {
		t.Fatal("unconsumed responses")
	}
	after := ackCounters(t)
	for label, want := range map[string]float64{"client": 6, "inserted": 1, "accepted": 1, "inserted_follow_up_failed": 1, "accepted_follow_up_failed": 1, "unacknowledged": 2} {
		if n := after[label] - before[label]; n != want {
			t.Errorf("%s increment %g want %g", label, n, want)
		}
	}
}
