package metrics

import (
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func TestAudienceStatusCardinality(t *testing.T) {
	t.Cleanup(audienceResults.Reset)
	values := []string{"ready", "pending", "stale", "unknown", "unavailable"}
	for i := range 40 {
		values = append(values, "invalid-"+strconv.Itoa(i))
	}
	for _, x := range values {
		for _, y := range values {
			RecordAudienceResult(x, y)
		}
	}
	w := httptest.NewRecorder()
	Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	n, total := 0, 0
	for _, line := range strings.Split(w.Body.String(), "\n") {
		if !strings.HasPrefix(line, "nostrmash_api_audience_results_total{") {
			continue
		}
		if strings.Contains(line, "invalid-") {
			t.Fatal("unbounded label")
		}
		v, err := strconv.Atoi(strings.Fields(line)[1])
		if err != nil {
			t.Fatal(err)
		}
		n++
		total += v
	}
	if n != 36 || total != len(values)*len(values) {
		t.Fatalf("series=%d total=%d", n, total)
	}
}

func BenchmarkAudienceResult(b *testing.B) {
	RecordAudienceResult("ready", "pending")
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		RecordAudienceResult("ready", "pending")
	}
}
