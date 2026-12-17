package runtime

import (
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

// writeRelaysFromKind10002 returns relay URLs from a kind-10002 event whose
// NIP-65 marker is missing or "write". Read-only relays are skipped.
// relay_lists_latest drops that marker, so the crawl reads the raw event.
func writeRelaysFromKind10002(raw []byte) []string {
	return nostr.WriteRelaysFromKind10002(raw)
}

// selectContactCrawlRelays prefers the author's write relays when they are on
// the crawl allowlist, then fills remaining slots from allowlisted ingest relays.
// Disabled relays are dropped from both lists. The result is normalized and capped.
func selectContactCrawlRelays(writeRelays, fallback, allowlist, disabled []string, requireTLS bool, max int) []string {
	if max <= 0 {
		max = 3
	}
	opts := relayurl.NormalizeOptions{RequireTLS: requireTLS}
	allow := normalizedRelaySet(allowlist, opts)
	blocked := normalizedRelaySet(disabled, opts)
	picked := filterNormalizedRelays(writeRelays, opts, func(relayURL string) bool {
		if _, ok := allow[relayURL]; !ok {
			return false
		}
		_, skip := blocked[relayURL]
		return !skip
	})
	fallback = filterNormalizedRelays(fallback, opts, func(relayURL string) bool {
		if _, ok := allow[relayURL]; !ok {
			return false
		}
		_, skip := blocked[relayURL]
		return !skip
	})
	seen := normalizedRelaySet(picked, opts)
	for _, relayURL := range fallback {
		if _, exists := seen[relayURL]; !exists {
			picked = append(picked, relayURL)
		}
	}
	if len(picked) > max {
		return append([]string(nil), picked[:max]...)
	}
	return picked
}

func normalizedRelaySet(relays []string, opts relayurl.NormalizeOptions) map[string]struct{} {
	out := make(map[string]struct{}, len(relays))
	for _, relayURL := range relays {
		normalized, err := relayurl.Normalize(relayURL, opts)
		if err != nil || normalized == "" {
			continue
		}
		out[normalized] = struct{}{}
	}
	return out
}

func filterNormalizedRelays(relays []string, opts relayurl.NormalizeOptions, keep func(string) bool) []string {
	if len(relays) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(relays))
	out := make([]string, 0, len(relays))
	for _, relayURL := range relays {
		normalized, err := relayurl.Normalize(relayURL, opts)
		if err != nil || normalized == "" {
			continue
		}
		if _, ok := seen[normalized]; ok {
			continue
		}
		if keep != nil && !keep(normalized) {
			continue
		}
		seen[normalized] = struct{}{}
		out = append(out, normalized)
	}
	return out
}
