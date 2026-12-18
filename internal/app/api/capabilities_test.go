package appapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
)

func TestCapabilitiesDoesNotClaimHistoricalCoverage(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		r := httptest.NewRecorder()
		capabilities(enabled)(r, httptest.NewRequest(http.MethodGet, "/api/v1/capabilities", nil))
		var payload struct {
			Version  int                                           `json:"version"`
			Applied  string                                        `json:"applied_policy"`
			Features map[lifecycle.Feature]lifecycle.FeatureStatus `json:"features"`
		}
		if err := json.Unmarshal(r.Body.Bytes(), &payload); err != nil {
			t.Fatal(err)
		}
		primal := payload.Features[lifecycle.Primal]
		if payload.Version != 1 || payload.Applied != "legacy" || primal.VersionedSocket == nil ||
			*primal.VersionedSocket != enabled || primal.Coverage != "unknown" || r.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("bad capability contract: %+v", payload)
		}
	}
}
