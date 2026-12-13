package runtime

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/store"
)

type contactListCrawlStore interface {
	SeedContactListCrawl(ctx context.Context, batch int, rescanInterval time.Duration) (int, error)
	ClaimContactListCrawl(ctx context.Context, limit int, lease time.Duration) ([]store.ContactListCrawlEntry, error)
	MarkContactListCrawlFetched(ctx context.Context, pubkey string, foundList bool, cooldown time.Duration) error
	MarkContactListCrawlFailed(ctx context.Context, pubkey string, retryAfter time.Duration, cause error) error
	EnqueueContactListCrawl(ctx context.Context, pubkeys []string, hop int, maxPending int) (int, error)
	ContactListCrawlDueByHop(ctx context.Context) (map[int]int, error)
	LatestKind10002Raw(ctx context.Context, pubkey string) ([]byte, error)
	CheckContactListCrawl(ctx context.Context, author, eventID string) (string, error)
}

var _ contactListCrawlStore = (*store.PostgresStore)(nil)

func runContactListCrawlLoop(
	ctx context.Context,
	log *slog.Logger,
	st contactListCrawlStore,
	cfg config.IngestorContactCrawlConfig,
	fallbackRelays []string,
	relayAllowlist []string,
	disabledRelays []string,
	requireTLS bool,
	fetcher crawlPageFetcher,
	onMessage backfill.MessageHandler,
) {
	if st == nil || fetcher == nil || onMessage == nil || !cfg.Enabled {
		return
	}
	if log == nil {
		log = slog.Default()
	}
	metrics.SetContactListCrawlRunning(true)
	defer metrics.SetContactListCrawlRunning(false)
	run := func() {
		runContactListCrawlCycle(ctx, log, st, cfg, fallbackRelays, relayAllowlist, disabledRelays, requireTLS, fetcher, onMessage)
		metrics.RecordContactListCrawlCycle()
	}
	run()
	if cfg.Interval <= 0 {
		return
	}
	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			run()
		}
	}
}

func runContactListCrawlCycle(
	ctx context.Context,
	log *slog.Logger,
	st contactListCrawlStore,
	cfg config.IngestorContactCrawlConfig,
	fallbackRelays []string,
	relayAllowlist []string,
	disabledRelays []string,
	requireTLS bool,
	fetcher crawlPageFetcher,
	onMessage backfill.MessageHandler,
) {
	if log == nil {
		log = slog.Default()
	}
	if err := ctx.Err(); err != nil {
		return
	}
	seeded, err := st.SeedContactListCrawl(ctx, cfg.SeedBatch, cfg.SeedRescanInterval)
	if err != nil {
		log.Warn("contact_list_crawl_seed_failed", "error", err)
	}
	claimLease := max(cfg.RetryDelay, time.Minute)
	claimed, err := st.ClaimContactListCrawl(ctx, min(cfg.BatchSize, crawlMaxBatch), claimLease)
	if err != nil {
		metrics.IncContactListCrawlCycle("claim_error")
		log.Warn("contact_list_crawl_claim_failed", "error", err)
		return
	}
	defer publishContactListCrawlDepth(ctx, log, st, cfg.MaxHops)

	if len(claimed) == 0 {
		metrics.IncContactListCrawlCycle("empty")
		if seeded > 0 {
			log.Info("contact_list_crawl_cycle", "seeded", seeded, "claimed", 0)
		} else {
			log.Debug("contact_list_crawl_cycle", "seeded", 0, "claimed", 0)
		}
		return
	}

	allow := relayAllowlist
	if len(cfg.RelayAllowlist) > 0 {
		allow = cfg.RelayAllowlist
	}
	ctx, cancel := context.WithTimeout(ctx, 50*time.Second)
	defer cancel()
	routes := make(map[string][]string, len(claimed))
	metadataRoutes := make(map[string][]string)
	for _, entry := range claimed {
		if !contactlist.ValidPubkey(entry.Pubkey) {
			continue
		}
		raw, err := st.LatestKind10002Raw(ctx, entry.Pubkey)
		if err != nil {
			log.Warn("contact_list_crawl_relay_list_failed", "error", err)
		}
		relays := selectContactCrawlRelays(writeRelaysFromKind10002(raw), fallbackRelays, allow, disabledRelays, requireTLS, min(cfg.MaxRelaysPerPubkey, crawlMaxRoutes))
		routes[entry.Pubkey] = relays
		if len(raw) == 0 && len(relays) > 0 && len(metadataRoutes) < crawlFilterAuthors {
			metadataRoutes[entry.Pubkey] = relays[:1]
		}
	}
	lists := fetchCrawlAuthors(ctx, fetcher, routes, 3)
	found, missing, failures, enqueued := 0, 0, 0, 0
	for _, entry := range claimed {
		if ctx.Err() != nil {
			return
		}
		result := lists[entry.Pubkey]
		outcome, err := reconcileCrawlAuthor(ctx, st, onMessage, entry.Pubkey, result)
		if err == nil && outcome == "current" && entry.Hop < cfg.MaxHops {
			contacts := contactlist.Targets(entry.Pubkey, result.best.event.Tags)
			n, enqueueErr := st.EnqueueContactListCrawl(ctx, contacts, entry.Hop+1, cfg.MaxPending)
			err = enqueueErr
			enqueued += n
		}
		if err == nil {
			err = st.MarkContactListCrawlFetched(ctx, entry.Pubkey, outcome == "current", cfg.RefetchInterval)
		}
		if err != nil {
			if markErr := st.MarkContactListCrawlFailed(ctx, entry.Pubkey, cfg.RetryDelay, err); markErr != nil {
				log.Warn("contact_list_crawl_mark_failed", "error", markErr)
			}
			failures++
			metrics.IncContactListCrawlPubkey("error")
			if outcome != "current" && outcome != "missing" {
				metrics.IncContactListCrawlPubkey(outcome)
			}
			continue
		}
		metrics.RecordContactListCrawlCheck()
		if outcome == "current" {
			found++
			metrics.IncContactListCrawlPubkey("found")
		} else {
			missing++
			metrics.IncContactListCrawlPubkey("missing")
		}
	}

	// Optional metadata discovery has a smaller, distinct request budget.
	// It cannot make a missing or failed kind-3 request look successful.
	for _, metadata := range fetchCrawlAuthors(ctx, fetcher, metadataRoutes, 10002) {
		if candidate := metadata.best; candidate.event != nil && ctx.Err() == nil {
			if err := onMessage(ctx, candidate.relay, candidate.payload); err != nil {
				log.Warn("contact_list_crawl_relay_metadata_failed", "error", err)
			}
		}
	}
	metrics.AddContactListCrawlTagsEnqueued(float64(enqueued))
	switch {
	case failures == 0:
		metrics.IncContactListCrawlCycle("success")
	case found+missing > 0:
		metrics.IncContactListCrawlCycle("partial")
	default:
		metrics.IncContactListCrawlCycle("error")
	}
	log.Info(
		"contact_list_crawl_cycle",
		"seeded", seeded,
		"claimed", len(claimed),
		"found", found,
		"missing", missing,
		"failures", failures,
		"enqueued", enqueued,
	)
}

func publishContactListCrawlDepth(ctx context.Context, log *slog.Logger, st contactListCrawlStore, maxHops int) {
	depths, err := st.ContactListCrawlDueByHop(ctx)
	if err != nil {
		log.Warn("contact_list_crawl_depth_failed", "error", err)
		return
	}
	if depths == nil {
		depths = map[int]int{}
	}
	if maxHops < 0 {
		maxHops = 0
	}
	for hop := 0; hop <= maxHops; hop++ {
		metrics.SetContactListCrawlQueueDepth(strconv.Itoa(hop), float64(depths[hop]))
	}
}
