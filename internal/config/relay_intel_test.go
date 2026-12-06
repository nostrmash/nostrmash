package config

import (
	"strings"
	"testing"
	"time"
)

func TestRelayIntelWorkerUsesProbeSettingsWithoutAnAllowlist(t *testing.T) {
	t.Setenv("RELAY_INTEL_ENABLED", "true")
	t.Setenv("RELAY_INTEL_ACTIVE_PROBES", "true")
	t.Setenv("RELAY_INTEL_GIFTWRAP_PROBES", "true")
	t.Setenv("RELAY_INTEL_PROBE_ALLOWLIST", "")
	t.Setenv("RELAY_INTEL_PROBE_GLOBAL_PER_HOUR", "")
	t.Setenv("RELAY_INTEL_PROBE_MIN_INTERVAL", "")
	t.Setenv("RELAY_INTEL_PROBE_SECRET_KEY", strings.Repeat("ab", 32))

	cfg, err := LoadRelayIntel(true)
	if err != nil || cfg.ProbeConfigError != nil {
		t.Fatalf("startup error=%v probe error=%v", err, cfg.ProbeConfigError)
	}
	if !cfg.ActiveProbes || !cfg.GiftwrapProbes || cfg.ProbeSecretKey == "" {
		t.Fatal("worker probe configuration was not enabled")
	}
	if cfg.ProbeGlobalPerHour != 20 || cfg.ProbeMinInterval != 24*time.Hour {
		t.Fatalf("probe budgets: per hour=%d interval=%v", cfg.ProbeGlobalPerHour, cfg.ProbeMinInterval)
	}
}

func TestRelayIntelAPIIgnoresWorkerProbeSettings(t *testing.T) {
	t.Setenv("RELAY_INTEL_ENABLED", "true")
	t.Setenv("RELAY_INTEL_OPTIMIZE_CONCURRENCY", "6")
	t.Setenv("RELAY_INTEL_ACTIVE_PROBES", "true")
	t.Setenv("RELAY_INTEL_GIFTWRAP_PROBES", "true")
	t.Setenv("RELAY_INTEL_PROBE_SECRET_KEY", "abcd")
	t.Setenv("RELAY_INTEL_PROBE_GLOBAL_PER_HOUR", "bad")
	t.Setenv("RELAY_INTEL_PROBE_MIN_INTERVAL", "invalid")

	cfg, err := LoadRelayIntel(false)
	if err != nil || cfg.ProbeConfigError != nil {
		t.Fatalf("startup error=%v probe error=%v", err, cfg.ProbeConfigError)
	}
	if !cfg.Enabled || cfg.ActiveProbes || cfg.GiftwrapProbes || cfg.ProbeSecretKey != "" || cfg.OptimizeConcurrency != 6 {
		t.Fatal("API loaded worker probe settings or lost its optimizer configuration")
	}
}

func TestRelayIntelWorkerDisablesProbesOnInvalidSettings(t *testing.T) {
	for _, tc := range []struct{ name, active, key, budget, interval, want string }{
		{"missing key", "true", "", "20", "24h", "requires RELAY_INTEL_PROBE_SECRET_KEY"},
		{"malformed key", "true", "abcd", "20", "24h", "32-byte hex"},
		{"over budget", "true", strings.Repeat("cd", 32), "61", "24h", "must be <= 60"},
		{"invalid interval", "true", strings.Repeat("cd", 32), "20", "invalid", "RELAY_INTEL_PROBE_MIN_INTERVAL"},
		{"giftwrap alone", "false", "", "20", "24h", "requires RELAY_INTEL_ACTIVE_PROBES"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("RELAY_INTEL_ENABLED", "true")
			t.Setenv("RELAY_INTEL_STATS_ENABLED", "true")
			t.Setenv("RELAY_INTEL_BACKFILL_ENABLED", "true")
			t.Setenv("RELAY_INTEL_ACTIVE_PROBES", tc.active)
			t.Setenv("RELAY_INTEL_GIFTWRAP_PROBES", "true")
			t.Setenv("RELAY_INTEL_PROBE_SECRET_KEY", tc.key)
			t.Setenv("RELAY_INTEL_PROBE_GLOBAL_PER_HOUR", tc.budget)
			t.Setenv("RELAY_INTEL_PROBE_MIN_INTERVAL", tc.interval)
			cfg, err := LoadRelayIntel(true)
			if err != nil {
				t.Fatalf("worker failed startup: %v", err)
			}
			if cfg.ProbeConfigError == nil || !strings.Contains(cfg.ProbeConfigError.Error(), tc.want) {
				t.Fatalf("probe diagnostic=%v, want %q", cfg.ProbeConfigError, tc.want)
			}
			if !cfg.StatsEnabled || !cfg.BackfillEnabled || cfg.ActiveProbes || cfg.GiftwrapProbes || cfg.ProbeSecretKey != "" {
				t.Fatal("invalid probes were not isolated from normal maintenance")
			}
		})
	}
}
