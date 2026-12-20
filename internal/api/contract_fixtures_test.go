package api

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/nostrmash/nostrmash/internal/testutil/openapitest"
)

func TestPublishedContractFixturesMatchOpenAPI(t *testing.T) {
	doc := openapitest.Document(t)
	root := openapitest.ModuleRoot(t)
	cases := []struct {
		file   string
		method string
		path   string
	}{
		{"capabilities.json", "get", "/api/v1/capabilities"},
		{"batch-counts.json", "post", "/api/v1/events/batch/counts"},
		{"event-counts.json", "get", "/api/v1/events/{id}/counts"},
		{"event-seen-on.json", "get", "/api/v1/events/{id}/seen-on"},
		{"events-batch.json", "post", "/api/v1/events/batch"},
		{"events-batch-degraded.json", "post", "/api/v1/events/batch"},
		{"weekly-analytics.json", "get", "/api/v1/authors/{pubkey}/analytics/weekly"},
		{"weekly-analytics-pending.json", "get", "/api/v1/authors/{pubkey}/analytics/weekly"},
	}
	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(root, "docs", "contracts", "fixtures", tc.file))
			if err != nil {
				t.Fatal(err)
			}
			var payload any
			if err := json.Unmarshal(raw, &payload); err != nil {
				t.Fatal(err)
			}
			openapitest.ValidateResponse(t, doc, tc.method, tc.path, payload)
		})
	}

	raw, err := os.ReadFile(filepath.Join(root, "docs", "contracts", "fixtures", "error.json"))
	if err != nil {
		t.Fatal(err)
	}
	var envelope any
	if err := json.Unmarshal(raw, &envelope); err != nil {
		t.Fatal(err)
	}
	openapitest.ValidateSchema(t, doc, map[string]any{"$ref": "#/components/schemas/ErrorEnvelope"}, envelope, "error")
}
