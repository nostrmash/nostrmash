package runtime

import (
	"context"
	cryptorand "crypto/rand"
	"errors"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/store"
)

type contactListCrawlStore interface {
	SeedContactListCrawl(ctx context.Context, batch int, rescanInterval time.Duration, cap int) (int, error)
	ClaimContactListFirstImport(ctx context.Context, author string, lease time.Duration) ([]store.ContactListCrawlEntry, error)
	ClaimContactListRefresh(ctx context.Context, author, predecessor string, lease time.Duration) ([]store.ContactListCrawlEntry, error)
	ClaimContactListCrawl(ctx context.Context, limit int, lease time.Duration) ([]store.ContactListCrawlEntry, error)
	MarkContactListCrawlFetched(ctx context.Context, entry store.ContactListCrawlEntry, winner string, maxHops int, cooldown time.Duration) error
	MarkContactListCrawlFailed(ctx context.Context, entry store.ContactListCrawlEntry, retryAfter time.Duration, cause error) error
	AdvanceContactListExpansion(ctx context.Context, maxHops, cap int) (int, error)
	ContactListCrawlDueByHop(ctx context.Context) (map[int]int, error)
	LatestKind10002Raw(ctx context.Context, pubkey string) ([]byte, error)
	CheckContactListCrawl(ctx context.Context, author, eventID string) (string, error)
}

var _ contactListCrawlStore = (*store.PostgresStore)(nil)

// crawlRecoveryAdmission must enforce the writer bound through canonical
// persistence and asynchronous derivation, including predecessor edge writes.
type crawlRecoveryAdmission struct {
	statusPath             string
	checkPressure          func(time.Time) error
	checkSlot              func(context.Context, crawlPermitGrant) error
	handle                 func(context.Context, store.ContactListCrawlEntry, crawlCandidate, time.Duration) error
	maxEdgeWritesPerAuthor int64
}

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
	admission *crawlRecoveryAdmission,
) {
	if st == nil || fetcher == nil || !cfg.Enabled {
		return
	}
	if log == nil {
		log = slog.Default()
	}
	if admission == nil || admission.handle == nil || admission.checkSlot == nil || admission.maxEdgeWritesPerAuthor <= 0 {
		metrics.IncContactListCrawlCycle("durable_admission_unavailable")
		log.Warn("contact_list_crawl_pilot_durable_admission_unavailable")
		return
	}
	pilot, err := newCrawlPilot(cfg.PilotFile, log, cryptorand.Reader)
	if err != nil {
		metrics.IncContactListCrawlCycle("pilot_hold")
		log.Warn("contact_list_crawl_pilot_held", "error", err)
		return
	}
	pilot.continuousPressure = admission.checkPressure
	if len(cfg.RelayAllowlist) == 0 {
		metrics.IncContactListCrawlCycle("pilot_hold")
		log.Warn("contact_list_crawl_pilot_requires_relay_allowlist")
		return
	}
	status := crawlStatus{Ready: pilot.process}
	publish := func() {
		if admission.statusPath == "" {
			return
		}
		if err := status.publish(admission.statusPath); err != nil {
			log.Warn("contact_crawl_status_unavailable")
		}
	}
	publish()
	defer metrics.SetContactListCrawlRunning(false)
	relayBackoff := &crawlBackoff{
		fetcher: fetcher, failureDelay: cfg.RetryDelay, relays: make(map[string]crawlRelayState),
	}
	var stopMonitor context.CancelFunc
	closeGrant := func() {
		if stopMonitor != nil {
			stopMonitor()
			stopMonitor = nil
		}
		if pilot != nil && pilot.guard != nil {
			pilot.guard.Close()
		}
		metrics.SetContactListCrawlRunning(false)
	}
	defer closeGrant()
	run := func() {
		cycleCtx, cancel, err := pilot.reserveAfterSlotCheck(ctx, cfg, admission.maxEdgeWritesPerAuthor, func(check context.Context, grant crawlPermitGrant) error {
			err := admission.checkSlot(check, grant)
			if err != nil && !errors.Is(err, jobs.ErrContactCrawlImportOccupied) && !errors.Is(err, jobs.ErrContactCrawlRetirementFull) {
				pilot.guard.Close()
			}
			return err
		})
		var receipt crawlReceipt
		if pilot.singleUse {
			receipt.Process = pilot.process
			defer func() {
				closeGrant()
				relayBackoff.finishGrant(&receipt)
				next, nextErr := newCrawlPilot(cfg.PilotFile, log, cryptorand.Reader)
				if nextErr != nil {
					pilot = nil
					return
				}
				pilot = next
				pilot.continuousPressure = admission.checkPressure
				status = crawlStatus{Ready: pilot.process, Last: receipt}
				publish()
			}()
		}
		if err != nil {
			metrics.SetContactListCrawlRunning(false)
			if errors.Is(err, jobs.ErrContactCrawlImportOccupied) {
				metrics.IncContactListCrawlCycle("pilot_admission_busy")
				return
			}
			if errors.Is(err, jobs.ErrContactCrawlRetirementFull) {
				metrics.IncContactListCrawlCycle("pilot_retirement_capacity")
				return
			}
			metrics.IncContactListCrawlCycle("pilot_hold")
			log.Info("contact_list_crawl_pilot_held", "error", err)
			return
		}
		defer cancel()
		metrics.SetContactListCrawlRunning(true)
		if stopMonitor == nil {
			relayBackoff.perRelayCap = pilot.perRelayCap
			monitorCtx, stop := context.WithCancel(ctx)
			stopMonitor = stop
			go pilot.monitor(monitorCtx)
		}
		if pilot.singleUse {
			grant, _ := cycleCtx.Value(crawlPermitGrantKey{}).(crawlPermitGrant)
			grant.receipt = &receipt
			relayBackoff.receipt = &receipt
			cycleCtx = context.WithValue(cycleCtx, crawlPermitGrantKey{}, grant)
		}
		runContactListCrawlCycle(cycleCtx, log, st, cfg, fallbackRelays, relayAllowlist, disabledRelays, requireTLS, relayBackoff, nil, admission)
		metrics.RecordContactListCrawlCycle()
	}
	run()
	if cfg.Interval <= 0 || pilot == nil {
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
			if pilot == nil {
				return
			}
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
	admission *crawlRecoveryAdmission,
) {
	if log == nil {
		log = slog.Default()
	}
	ctx, cancel := context.WithTimeout(ctx, 50*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return
	}
	var enqueued, seeded int
	var claimed []store.ContactListCrawlEntry
	var grant crawlPermitGrant
	claimLease := max(cfg.RetryDelay, time.Minute)
	var err error
	if admission != nil {
		var ok bool
		grant, ok = ctx.Value(crawlPermitGrantKey{}).(crawlPermitGrant)
		if !ok || (!grant.adaptive && !contactlist.ValidPubkey(grant.author)) {
			return
		}
		if grant.predecessor != "" {
			if frontier, supported := st.(interface {
				ClaimOrEnrollContactListRefresh(context.Context, string, string, time.Duration, int) ([]store.ContactListCrawlEntry, error)
			}); supported {
				claimed, err = frontier.ClaimOrEnrollContactListRefresh(ctx, grant.author, grant.predecessor, claimLease, cfg.MaxPending)
			} else {
				claimed, err = st.ClaimContactListRefresh(ctx, grant.author, grant.predecessor, claimLease)
			}
		} else if frontier, supported := st.(interface {
			ClaimOrEnrollContactListFirstImport(context.Context, string, time.Duration, int) ([]store.ContactListCrawlEntry, error)
		}); supported {
			claimed, err = frontier.ClaimOrEnrollContactListFirstImport(ctx, grant.author, claimLease, cfg.MaxPending)
		} else if grant.adaptive {
			picker, supported := st.(interface {
				ClaimNextContactListFirstImport(context.Context, time.Duration) ([]store.ContactListCrawlEntry, error)
			})
			if !supported {
				return
			}
			claimed, err = picker.ClaimNextContactListFirstImport(ctx, claimLease)
		} else {
			claimed, err = st.ClaimContactListFirstImport(ctx, grant.author, claimLease)
		}
	} else {
		enqueued, err = st.AdvanceContactListExpansion(ctx, cfg.MaxHops, cfg.MaxPending)
		if err != nil {
			log.Warn("contact_list_crawl_expansion_failed", "error", err)
		}
		metrics.AddContactListCrawlTagsEnqueued(float64(enqueued))
		seeded, err = st.SeedContactListCrawl(ctx, min(200, cfg.SeedBatch), cfg.SeedRescanInterval, cfg.MaxPending)
		if err != nil {
			log.Warn("contact_list_crawl_seed_failed", "error", err)
		}
		claimed, err = st.ClaimContactListCrawl(ctx, min(cfg.BatchSize, crawlMaxBatch), claimLease)
	}
	if err != nil {
		metrics.IncContactListCrawlCycle("claim_error")
		log.Warn("contact_list_crawl_claim_failed", "error", err)
		return
	}
	if admission == nil {
		defer publishContactListCrawlDepth(ctx, log, st, cfg.MaxHops)
	}

	if len(claimed) == 0 {
		metrics.IncContactListCrawlCycle("empty")
		if seeded > 0 {
			log.Info("contact_list_crawl_cycle", "seeded", seeded, "claimed", 0)
		} else {
			log.Debug("contact_list_crawl_cycle", "seeded", 0, "claimed", 0)
		}
		return
	}
	var claimSettled bool
	if renew, ok := st.(interface {
		ReleaseUnqueuedContactListFirstImport(context.Context, store.ContactListCrawlEntry) error
	}); admission != nil && ok {
		defer func() {
			if claimSettled {
				return
			}
			release, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer cancel()
			if err := renew.ReleaseUnqueuedContactListFirstImport(release, claimed[0]); err != nil {
				log.Warn("contact_list_crawl_claim_release_failed", "error", err)
			}
		}()
	}
	allow := relayAllowlist
	if len(cfg.RelayAllowlist) > 0 {
		allow = cfg.RelayAllowlist
	}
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
		if admission == nil && len(raw) == 0 && len(relays) > 0 && len(metadataRoutes) < crawlFilterAuthors {
			metadataRoutes[entry.Pubkey] = relays[:1]
		}
	}
	if grant.charge != nil && len(routes[claimed[0].Pubkey]) == 0 {
		return
	}
	lists := fetchCrawlAuthors(ctx, fetcher, routes, 3)
	found, missing, failures, queued := 0, 0, 0, 0
	for _, entry := range claimed {
		if ctx.Err() != nil {
			return
		}
		result := lists[entry.Pubkey]
		if r := grant.receipt; r != nil {
			r.Complete = result.complete
			if e := result.best.event; e != nil {
				r.SignedBytes = len(result.best.payload)
				r.Targets = len(contactlist.Targets(e.Pubkey, e.Tags))
			}
		}
		handler := onMessage
		if admission != nil {
			if result.complete && result.best.event != nil {
				err = admission.handle(ctx, entry, result.best, cfg.RefetchInterval)
				if err == nil {
					claimSettled = true
					queued++
					metrics.IncContactListCrawlPubkey("admission_queued")
					continue
				}
				if markErr := st.MarkContactListCrawlFailed(ctx, entry, crawlRetryDelay(cfg.RetryDelay), err); markErr != nil {
					log.Warn("contact_list_crawl_mark_failed", "error", markErr)
				} else {
					claimSettled = true
				}
				failures++
				metrics.IncContactListCrawlPubkey("admission_not_queued")
				continue
			}
			// A partial relay result cannot authorize scoped admission.
			handler = func(context.Context, string, []byte) error { return nil }
		}
		outcome, err := reconcileCrawlAuthor(ctx, st, handler, entry.Pubkey, result)
		if err == nil {
			winner := ""
			cooldown := min(cfg.RefetchInterval, 24*time.Hour)
			if outcome == "current" {
				winner = result.best.event.ID
				cooldown = cfg.RefetchInterval
			}
			err = st.MarkContactListCrawlFetched(ctx, entry, winner, cfg.MaxHops, cooldown)
		}
		if err != nil {
			if markErr := st.MarkContactListCrawlFailed(ctx, entry, crawlRetryDelay(cfg.RetryDelay), err); markErr != nil {
				log.Warn("contact_list_crawl_mark_failed", "error", markErr)
			} else {
				claimSettled = true
			}
			failures++
			metrics.IncContactListCrawlPubkey("error")
			if outcome != "current" && outcome != "missing" {
				metrics.IncContactListCrawlPubkey(outcome)
			}
			continue
		}
		claimSettled = true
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
	switch {
	case failures == 0:
		metrics.IncContactListCrawlCycle("success")
	case found+missing+queued > 0:
		metrics.IncContactListCrawlCycle("partial")
	default:
		metrics.IncContactListCrawlCycle("error")
	}
	log.Info(
		"contact_list_crawl_cycle",
		"seeded", seeded,
		"claimed", len(claimed),
		"queued", queued,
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

// Jitter spreads retries without increasing the configured maximum delay.
func crawlRetryDelay(base time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	return base/2 + time.Duration(rand.Int64N(int64(base-base/2))) //nolint:gosec // G404: retry jitter only spreads load.
}
