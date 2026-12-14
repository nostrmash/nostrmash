package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadCrawlRetirementPermitRequiresPrivateExactFile(t *testing.T) {
	id := strings.Repeat("a", 64)
	valid := `{"event_id":"` + id + `","valid_until":"2026-12-14T08:00:15Z","max_wal_bytes":1024,"pressure_safe":true,"pressure_healthy_until":"2026-12-14T08:00:15Z"}`
	for _, tc := range []struct {
		name, payload string
		mode          os.FileMode
		accepted      bool
	}{
		{"private", valid, 0600, true},
		{"other writers", valid, 0620, false},
		{"trailing", valid + valid, 0600, false},
		{"oversized", valid + strings.Repeat(" ", 4096), 0600, false},
		{"unrecognized", strings.Replace(valid, "event_id", "wrong", 1), 0600, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "permit")
			if err := os.WriteFile(path, []byte(tc.payload), tc.mode); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, tc.mode); err != nil {
				t.Fatal(err)
			}
			permit, err := readCrawlRetirementPermit(path)
			if tc.accepted {
				if err != nil || permit.EventID != id || permit.MaxWALBytes != 1024 || !permit.PressureSafe {
					t.Fatalf("permit = %+v, %v", permit, err)
				}
			} else if err == nil {
				t.Fatal("invalid permit accepted")
			}
		})
	}
}
