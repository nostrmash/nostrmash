package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadPinsBindsExternalReferencesToThePreview(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pins.json")
	id := strings.Repeat("a", 64)
	valid := `{"policy_digest":"fixture","owner":"smartflowsocial","event_ids":["` + id + `"]}`
	for _, test := range []struct {
		name string
		body string
		ok   bool
	}{
		{"matched owner and digest", valid, true},
		{"different generation", strings.Replace(valid, "fixture", "prior", 1), false},
		{"unknown owner", strings.Replace(valid, "smartflowsocial", "unknown", 1), false},
		{"trailing data", valid + "{}", false},
		{"oversized input", valid + strings.Repeat(" ", 21000), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(test.body), 0600); err != nil {
				t.Fatal(err)
			}
			pins, err := readPins(path, "fixture")
			if test.ok && (err != nil || len(pins.EventIDs) != 1 || pins.Owner != "smartflowsocial") {
				t.Fatalf("valid pin manifest did not resolve: %v", err)
			}
			if !test.ok && err == nil {
				t.Fatal("invalid pin manifest resolved")
			}
		})
	}
}
