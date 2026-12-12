package api

import (
	"context"
	"os"
	"slices"
	"strings"

	"github.com/nostrmash/nostrmash/internal/relayurl"
)

const noVerifiedWindows = "{}"

// Use the configured live relay set, excluding explicitly disabled relays.
// Dynamically discovered relays can add observations but do not define the
// scope of a verified comparison.
func analyticsCoverageRelays() []string {
	normalize := func(raw string) string {
		normalized, _ := relayurl.Normalize(raw, relayurl.NormalizeOptions{})
		return normalized
	}
	disabled := make(map[string]bool)
	for _, raw := range strings.Split(os.Getenv("INGESTOR_RELAY_DISABLED"), ",") {
		disabled[normalize(raw)] = true
	}
	var scope []string
	for _, raw := range strings.Split(os.Getenv("INGESTOR_RELAY_URLS"), ",") {
		if id := normalize(raw); id != "" && !disabled[id] {
			scope = append(scope, id)
		}
	}
	slices.Sort(scope)
	return slices.Compact(scope)
}

func (h Handlers) analyticsVerifiedWindows(ctx context.Context, floor int64) (string, []string) {
	scope := analyticsCoverageRelays()
	if len(scope) == 0 || len(scope) > 100 {
		return noVerifiedWindows, nil
	}
	var result string
	if err := h.pool.QueryRow(ctx, `SELECT analytics_verified_windows($1::text[],$2)::text`, scope, floor).Scan(&result); err != nil {
		return noVerifiedWindows, nil
	}
	return result, scope
}

func verifiedRanges(windows []string) string {
	if len(windows) == 1 {
		return windows[0]
	}
	return noVerifiedWindows
}
