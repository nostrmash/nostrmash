package config

import (
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"time"
)

// RelayIntelConfig controls role-aware relay recommendations.
// ProbeSecretKey is loaded only for the worker. The API process leaves it empty
// even when the environment variable is present.
type RelayIntelConfig struct {
	Enabled             bool
	ProjectionEnabled   bool
	AllowPrivateNetwork bool
	StatsEnabled        bool
	StatsInterval       time.Duration
	BackfillEnabled     bool
	BackfillBatch       int
	BackfillInterval    time.Duration
	OptimizeConcurrency int
	ActiveProbes        bool
	ProbeSecretKey      string
	GiftwrapProbes      bool
	ProbeConfigError    error
	ProbeGlobalPerHour  int
	ProbeMinInterval    time.Duration
}

// LoadRelayIntel reads RELAY_INTEL_* variables.
// includeProbes is true only for the worker. Invalid optional probe settings
// disable synthetic publication and are reported separately from startup errors.
func LoadRelayIntel(includeProbes bool) (RelayIntelConfig, error) {
	statsInterval, err := getEnvPositiveDurationStrict("RELAY_INTEL_STATS_INTERVAL", 10*time.Minute)
	if err != nil {
		return RelayIntelConfig{}, err
	}
	backfillInterval, err := getEnvPositiveDurationStrict("RELAY_INTEL_BACKFILL_INTERVAL", 5*time.Second)
	if err != nil {
		return RelayIntelConfig{}, err
	}
	batch, err := getEnvPositiveIntStrict("RELAY_INTEL_BACKFILL_BATCH", 200)
	if err != nil {
		return RelayIntelConfig{}, err
	}
	if batch > 1000 {
		return RelayIntelConfig{}, fmt.Errorf("RELAY_INTEL_BACKFILL_BATCH must be <= 1000")
	}
	optimizeConcurrency, err := getEnvPositiveIntStrict("RELAY_INTEL_OPTIMIZE_CONCURRENCY", 4)
	if err != nil {
		return RelayIntelConfig{}, err
	}
	cfg := RelayIntelConfig{
		Enabled:             getEnvBool("RELAY_INTEL_ENABLED", true),
		ProjectionEnabled:   getEnvBool("RELAY_INTEL_PROJECTION_ENABLED", true),
		AllowPrivateNetwork: getEnvBool("RELAY_INTEL_ALLOW_PRIVATE_NETWORK", false),
		StatsEnabled:        getEnvBool("RELAY_INTEL_STATS_ENABLED", true),
		StatsInterval:       statsInterval,
		BackfillEnabled:     getEnvBool("RELAY_INTEL_BACKFILL_ENABLED", true),
		BackfillBatch:       batch,
		BackfillInterval:    backfillInterval,
		OptimizeConcurrency: optimizeConcurrency,
	}
	if !cfg.Enabled {
		cfg.ProjectionEnabled = false
	}
	if includeProbes {
		cfg.ProbeGlobalPerHour = 20
		cfg.ProbeMinInterval = 24 * time.Hour
		if cfg.Enabled {
			cfg.ProbeConfigError = loadActiveRelayProbes(&cfg)
		}
	}
	return cfg, nil
}

func loadActiveRelayProbes(cfg *RelayIntelConfig) error {
	giftwrap := getEnvBool("RELAY_INTEL_GIFTWRAP_PROBES", false)
	if !getEnvBool("RELAY_INTEL_ACTIVE_PROBES", false) {
		if giftwrap {
			return fmt.Errorf("RELAY_INTEL_GIFTWRAP_PROBES requires RELAY_INTEL_ACTIVE_PROBES")
		}
		return nil
	}
	perHour, err := getEnvPositiveIntStrict("RELAY_INTEL_PROBE_GLOBAL_PER_HOUR", cfg.ProbeGlobalPerHour)
	if err != nil {
		return err
	}
	if perHour > 60 {
		return fmt.Errorf("RELAY_INTEL_PROBE_GLOBAL_PER_HOUR must be <= 60")
	}
	interval, err := getEnvPositiveDurationStrict("RELAY_INTEL_PROBE_MIN_INTERVAL", cfg.ProbeMinInterval)
	if err != nil {
		return err
	}
	raw := strings.TrimSpace(os.Getenv("RELAY_INTEL_PROBE_SECRET_KEY"))
	if raw == "" {
		return fmt.Errorf("RELAY_INTEL_ACTIVE_PROBES requires RELAY_INTEL_PROBE_SECRET_KEY")
	}
	decoded, err := hex.DecodeString(raw)
	if err != nil || len(decoded) != 32 {
		return fmt.Errorf("RELAY_INTEL_PROBE_SECRET_KEY must be 32-byte hex")
	}
	cfg.ActiveProbes = true
	cfg.GiftwrapProbes = giftwrap
	cfg.ProbeSecretKey = raw
	cfg.ProbeGlobalPerHour = perHour
	cfg.ProbeMinInterval = interval
	return nil
}
