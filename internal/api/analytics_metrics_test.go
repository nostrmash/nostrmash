package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAnalyticsMetricsDictionary(t *testing.T) {
	w := httptest.NewRecorder()
	(Handlers{}).GetAnalyticsMetrics(w, httptest.NewRequest(http.MethodGet, "/api/v1/analytics/metrics", nil))
	var response struct {
		Version string             `json:"version"`
		Source  string             `json:"source"`
		Notes   string             `json:"notes"`
		Metrics []metricDefinition `json:"metrics"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusOK || response.Version != analyticsMetricDictionaryVersion ||
		response.Source != "nostrmash" || response.Notes == "" || w.Header().Get("Cache-Control") == "" {
		t.Fatalf("invalid dictionary envelope: %d %+v", w.Code, response)
	}
	ids := make(map[string]bool)
	for _, metric := range response.Metrics {
		if metric.ID == "" || ids[metric.ID] || metric.Label == "" || metric.Subject == "" ||
			metric.Unit == "" || metric.TimeBasis == "" || metric.Definition == "" || metric.Policy == "" {
			t.Fatalf("incomplete or duplicate definition: %+v", metric)
		}
		ids[metric.ID] = true
	}
	for _, id := range []string{"note-reactions", "note-replies", "note-reposts", "note-quotes", "note-zap-receipts",
		"note-zap-amount", "thread-replies", "thread-participants", "weekly-direct-replies", "weekly-zap-receipts", "weekly-zap-sats"} {
		if !ids[id] {
			t.Errorf("missing required metric %s", id)
		}
	}
}
