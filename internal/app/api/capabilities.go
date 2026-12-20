package appapi

import (
	"encoding/json"
	"net/http"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
)

// capabilities reports active contracts only. An operator preview never
// changes the visibility, result shape or capabilities of the existing API.
func capabilities(primalV1Enabled bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		policy := lifecycle.Legacy
		var generation uint64
		if serving, ok := lifecycle.ServingFromContext(r.Context()); ok {
			policy, generation = serving.Preset, serving.Generation
		}
		_ = json.NewEncoder(w).Encode(struct {
			Version    int                                           `json:"version"`
			Policy     lifecycle.Preset                              `json:"applied_policy"`
			Generation uint64                                        `json:"generation,omitempty"`
			Features   map[lifecycle.Feature]lifecycle.FeatureStatus `json:"features"`
		}{
			Version:    lifecycle.ConfigVersion,
			Policy:     policy,
			Generation: generation,
			Features:   lifecycle.PublicFeatures(primalV1Enabled),
		})
	}
}
