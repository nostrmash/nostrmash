package appapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/testutil/openapitest"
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
		var documented any
		if err := json.Unmarshal(r.Body.Bytes(), &documented); err != nil {
			t.Fatal(err)
		}
		openapitest.ValidateResponse(t, openapitest.Document(t), "get", "/api/v1/capabilities", documented)
		if enabled {
			raw, err := os.ReadFile(filepath.Join(openapitest.ModuleRoot(t), "docs", "contracts", "fixtures", "capabilities.json"))
			if err != nil {
				t.Fatal(err)
			}
			var fixture map[string]any
			if err := json.Unmarshal(raw, &fixture); err != nil {
				t.Fatal(err)
			}
			live := documented.(map[string]any)
			liveFeatures := live["features"].(map[string]any)
			fixtureFeatures := fixture["features"].(map[string]any)
			if len(liveFeatures) != len(fixtureFeatures) {
				t.Fatalf("capability fixture features %d, live %d", len(fixtureFeatures), len(liveFeatures))
			}
			for name := range liveFeatures {
				if _, ok := fixtureFeatures[name]; !ok {
					t.Fatalf("capability fixture missing feature %s", name)
				}
			}
		}
	}
}
