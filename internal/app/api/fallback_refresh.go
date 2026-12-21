package appapi

import (
	"context"
	"log/slog"
	"time"

	"github.com/nostrmash/nostrmash/internal/relaylookup"
	"github.com/nostrmash/nostrmash/internal/relayregistry"
)

type eventFallbackRanker interface {
	ListFastHealthyLookupRelays(ctx context.Context, limit int) ([]string, error)
}

var _ eventFallbackRanker = (*relayregistry.Store)(nil)

func runFallbackRefreshLoop(ctx context.Context, interval time.Duration, refresh func(context.Context)) {
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			refresh(ctx)
		}
	}
}

func refreshEventFallbackRelays(
	ctx context.Context,
	log *slog.Logger,
	client *relaylookup.Client,
	ranker eventFallbackRanker,
	staticURLs []string,
	fanout int,
) {
	if client == nil || ranker == nil {
		return
	}
	refreshCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ranked, err := ranker.ListFastHealthyLookupRelays(refreshCtx, fanout)
	if err != nil {
		log.Error("relay_fallback_registry_refresh_failed", "error", err)
		return
	}
	merged := client.SetRegistryRelays(ranked, staticURLs, max(fanout, 8))
	log.Info("relay_fallback_event_relays", "relays", merged, "ranked_count", len(ranked))
}

func refreshConfiguredRankingEligibility(ctx context.Context, log *slog.Logger, client *relaylookup.Client, registry lookupRelayHealth) {
	refreshCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	configured := canonicalPublicHints(append(client.EventRelays(), client.ProfileRelays()...))
	healthy, err := registry.FreshLookupRelaySet(refreshCtx, configured, time.Now().Add(-30*time.Minute))
	if err != nil {
		log.Warn("relay_fallback_ranking_health_refresh_failed", "error", err)
		return
	}
	client.SetConfiguredRankingEligibility(healthy)
	log.Info("relay_fallback_ranking_eligibility", "configured_count", len(configured), "healthy_count", len(healthy))
}
