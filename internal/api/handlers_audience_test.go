package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type audienceStatusReader struct {
	fakeEventReader
	status        readmodel.AudienceStatus
	retryObserved bool
	calls         int
}

func (s *audienceStatusReader) GetLocalAudience(_ context.Context, _ string, include bool) (readmodel.Audience, error) {
	s.calls++
	if include && s.retryObserved {
		return readmodel.Audience{}, errors.New("publication read")
	}
	n := int64(4)
	a := readmodel.Audience{
		Version:   readmodel.AudienceVersion,
		Observed:  readmodel.AudienceCount{Status: readmodel.AudienceReady, Count: &n},
		Qualified: readmodel.AudienceCount{Status: s.status},
	}
	if s.status == readmodel.AudienceReady {
		a.Qualified.Count = &n
	}
	return a, nil
}

func audienceCounters(t *testing.T) map[string]int {
	t.Helper()
	r := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	counts := map[string]int{}
	for _, line := range strings.Split(r.Body.String(), "\n") {
		if !strings.HasPrefix(line, "nostrmash_api_audience_results_total{") {
			continue
		}
		fields := strings.Fields(line)
		n, err := strconv.Atoi(fields[1])
		if err != nil {
			t.Fatal(err)
		}
		counts[fields[0]] = n
	}
	return counts
}

func TestAudienceStatusOncePerPreparedPayload(t *testing.T) {
	before := audienceCounters(t)
	reader := &audienceStatusReader{}
	h, err := NewHandlersWithOptions(reader, HandlersOptions{AudienceEnabled: true, AudienceQualified: true})
	if err != nil {
		t.Fatal(err)
	}
	key := strings.Repeat("a", 64)
	run := func(h Handlers, key string, code int) readmodel.Audience {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/api/v1/profiles/"+key+"/audience", nil)
		r.SetPathValue("pubkey", key)
		w := httptest.NewRecorder()
		h.GetAudience(w, r)
		if w.Code != code {
			t.Fatalf("status %d, want %d", w.Code, code)
		}
		var a readmodel.Audience
		if code == http.StatusOK {
			if w.Header().Get("Cache-Control") != "no-store" {
				t.Fatal("missing no-store")
			}
			if err := json.Unmarshal(w.Body.Bytes(), &a); err != nil {
				t.Fatal(err)
			}
		}
		return a
	}
	run(Handlers{}, key, http.StatusNotFound)
	run(h, "bad", http.StatusBadRequest)
	expected := map[string]int{}
	add := func(status string) {
		expected["nostrmash_api_audience_results_total{observed=\"ready\",qualified=\""+status+"\"}"]++
	}
	for _, v := range []string{"ready", "stale", "unknown", "pending", "unavailable", key} {
		reader.status = readmodel.AudienceStatus(v)
		a := run(h, key, http.StatusOK)
		if a.Qualified.Status != reader.status || (a.Qualified.Count != nil) != (v == "ready") {
			t.Fatalf("response changed for %s", v)
		}
		if v == key {
			v = "other"
		}
		add(v)
	}
	reader.retryObserved = true
	a := run(h, key, http.StatusOK)
	if a.Qualified.Status != readmodel.AudienceUnavailable || a.Observed.Status != readmodel.AudienceReady || reader.calls != 8 {
		t.Fatalf("fallback %+v calls %d", a, reader.calls)
	}
	add("unavailable")
	after := audienceCounters(t)
	for k, n := range after {
		if n-before[k] != expected[k] || strings.Contains(k, key) {
			t.Fatalf("unexpected series %s delta %d", k, n-before[k])
		}
		delete(expected, k)
	}
	if len(expected) != 0 {
		t.Fatalf("missing series %v", expected)
	}
}
