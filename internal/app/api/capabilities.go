package appapi

import (
	"encoding/json"
	"net/http"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
)

// capabilities reports active contracts only. An operator preview never
// changes the visibility, result shape or capabilities of the existing API.
func capabilities(primalV1Enabled bool) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(struct {
			Version  int                                           `json:"version"`
			Policy   string                                        `json:"applied_policy"`
			Features map[lifecycle.Feature]lifecycle.FeatureStatus `json:"features"`
		}{
			Version:  lifecycle.ConfigVersion,
			Policy:   "legacy",
			Features: lifecycle.PublicFeatures(primalV1Enabled),
		})
	}
}
