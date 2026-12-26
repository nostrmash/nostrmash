package relaylookup

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

func TestDialMarkEvidence(t *testing.T) {
	for _, tt := range []struct {
		code int
		want string
	}{{429, "cooldown_429"}, {403, "cooldown_403"}, {502, "cooldown_5xx"}, {400, "cooldown_other_http"}} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(tt.code) }))
		url := "ws" + strings.TrimPrefix(srv.URL, "http")
		c := NewClient([]string{url}, time.Second, 1)
		before := attemptCount(t, "first", tt.want)
		_, err := c.collectFromRelaysFanout(t.Context(), c.EventRelays(), map[string]any{"kinds": []int{1}}, 1, 1)
		srv.Close()
		if err == nil || len(c.readyRelays([]string{url})) != 0 {
			t.Fatal("missing existing cooldown", err)
		}
		if got := attemptCount(t, "first", tt.want) - before; got != 1 {
			t.Fatalf("expected one %s, got %v", tt.want, got)
		}
	}
}
func attemptCount(t *testing.T, pos, result string) float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(rec.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range families["nostrmash_lookup_relay_attempts_total"].GetMetric() {
		labels := map[string]string{}
		for _, l := range m.GetLabel() {
			labels[l.GetName()] = l.GetValue()
		}
		if len(labels) != 3 {
			t.Fatal("unexpected dimensions")
		}
		if labels["entity"] == "event" && labels["position"] == pos && labels["result"] == result {
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

func TestBoundedAttemptLabels(t *testing.T) {
	pool := []string{"wss://one.example", "wss://two.example", "wss://three.example"}
	c := NewSplitClient(Config{EventURLs: pool, ProfileURLs: []string{pool[2]}})
	c.SetRegistryRelays([]string{"wss://alternate.example"}, pool, 4)
	if c.startupPosition("event", pool[2]) != "third" || c.startupPosition("profile", pool[2]) != "first" ||
		c.startupPosition("event", "wss://alternate.example") != "other" || c.startupPosition("profile", "") != "other" {
		t.Fatal("position changed")
	}
	for _, tc := range []struct {
		dial   *relayDialError
		marked bool
		result relayResult
		want   string
	}{
		{&relayDialError{err: context.Canceled}, false, relayResult{}, "dial_abandoned"},
		{&relayDialError{err: &net.DNSError{}}, true, relayResult{}, "cooldown_dns"},
		{&relayDialError{err: context.DeadlineExceeded}, true, relayResult{timedOut: true}, "cooldown_timeout"},
		{&relayDialError{err: errors.New("private")}, true, relayResult{}, "cooldown_transport"},
		{nil, false, relayResult{err: context.Canceled}, "response_error"},
		{nil, false, relayResult{page: relayPage{complete: true}}, "answered"},
		{nil, false, relayResult{}, "partial"},
	} {
		if got := attemptDisposition(tc.dial, tc.marked, tc.result); got != tc.want {
			t.Fatal(got, tc.want)
		}
	}
}
