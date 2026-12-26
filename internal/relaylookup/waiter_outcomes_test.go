package relaylookup

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func waiterValues(t *testing.T, entity string) map[string]float64 {
	t.Helper()
	r := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/metrics", nil))
	parser := expfmt.NewTextParser(model.LegacyValidation)
	data, err := parser.TextToMetricFamilies(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, m := range data["nostrmash_lookup_relay_waiters_total"].GetMetric() {
		labels := map[string]string{}
		for _, pair := range m.GetLabel() {
			labels[pair.GetName()] = pair.GetValue()
		}
		if len(labels) != 3 {
			t.Fatal("unexpected dimension")
		}
		if labels["entity"] == entity {
			out[labels["role"]+"/"+labels["result"]] = m.GetCounter().GetValue()
		}
	}
	return out
}
func assertWaiterDelta(t *testing.T, entity string, before, expected map[string]float64) {
	t.Helper()
	after := waiterValues(t, entity)
	for k, n := range after {
		if n-before[k] != expected[k] {
			t.Errorf("%s increment = %g want %g", k, n-before[k], expected[k])
		}
	}
	for k, n := range expected {
		if after[k]-before[k] != n {
			t.Errorf("%s missing increment", k)
		}
	}
}

func TestProfileDirectWaiterConservation(t *testing.T) {
	before := waiterValues(t, "profile")
	var calls atomic.Int32
	started, finish := make(chan struct{}), make(chan struct{})
	done := sync.OnceFunc(func() { close(finish) })
	defer done()
	relay := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-finish:
		case <-t.Context().Done():
			return
		}
		_ = conn.WriteJSON([]any{"EOSE", sub})
	})
	client := NewSplitClient(Config{ProfileURLs: []string{relay}, Bounded: true, Timeout: 3 * time.Second})
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileSummary, "browser")
	key := []string{strings.Repeat("a", 64)}
	owner, cancel := context.WithCancel(ctx)
	defer cancel()
	run := func(c context.Context) <-chan error {
		result := make(chan error, 1)
		go func() { _, err := client.FetchProfilesByPubkeys(c, key); result <- err }()
		return result
	}
	a := run(owner)
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("relay not started")
	}
	b := run(ctx)
	waitLookupTestCondition(t, func() bool {
		client.profiles.mu.Lock()
		defer client.profiles.mu.Unlock()
		for _, batch := range client.profiles.pending {
			return batch.waiters == 2
		}
		return false
	})
	cancel()
	if err := <-a; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	done()
	if err := <-b; err != nil {
		t.Fatal(err)
	}
	if err := <-run(ctx); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatal(calls.Load())
	}
	assertWaiterDelta(t, "profile", before, map[string]float64{"leader/waiter_canceled": 1, "follower/miss": 1, "negative_cache/miss": 1})
}
