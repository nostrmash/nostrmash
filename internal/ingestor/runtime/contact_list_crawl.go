package runtime

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
)

// The existing host admission mount communicates aggregate headroom only.
// A heartbeat cannot nominate authors, relays, events or individual jobs.
type graphPressure = contactlist.GraphPressure

func (g *continuousAdmission) graphWindow(path string, ref store.LifecycleProposalRef, now time.Time) (graphPressure, error) {
	var p graphPressure
	if _, err := readBootstrapJSON(path, &p); err != nil || p.Allow == nil || !*p.Allow ||
		p.Tier == nil || *p.Tier < 0 || *p.Tier > 4 || p.Maintenance == nil ||
		p.Epoch != g.config.DatasetEpoch || p.MountID != g.config.AdmissionMountID || p.PGSystemID != g.config.AdmissionPGSystemID ||
		p.Generation == 0 || p.Generation != ref.Generation || p.Digest == "" || p.Digest != ref.Digest ||
		p.ObservedAt.After(now) || now.Sub(p.ObservedAt) >= continuousObservationLifetime || g.check(now) != nil {
		return graphPressure{}, errContinuousHold
	}
	return p, nil
}

type crawlRecoveryAdmission struct {
	window    func(time.Time) (graphPressure, error)
	checkSlot func(context.Context, string) error
	handle    func(context.Context, string, store.ContactDispatch, crawlCandidate, time.Duration, graphPressure) error
}

func runContactListCrawlLoop(ctx context.Context, log *slog.Logger, st *store.LiveLifecycle, cfg config.IngestorContactCrawlConfig,
	fallback, allow, disabled []string, tls bool, fetcher crawlPageFetcher, admission *crawlRecoveryAdmission) {
	if !cfg.Enabled || st == nil || fetcher == nil || admission == nil || admission.window == nil || cfg.Interval <= 0 || !tls || len(cfg.RelayAllowlist) == 0 || len(allow) == 0 {
		return
	}
	var boot [16]byte
	_, _ = rand.Read(boot[:])
	process := hex.EncodeToString(boot[:])
	guard := &crawlBackoff{fetcher: fetcher, failureDelay: cfg.RetryDelay, relays: make(map[string]crawlRelayState)}
	// Wait after the claim. A fixed ticker races the database dispatch deadline.
	defer metrics.SetContactListCrawlRunning(false)
	for ctx.Err() == nil {
		outcome := dispatchContact(ctx, process, st, cfg, fallback, allow, disabled, tls, guard, admission)
		metrics.IncContactListCrawlCycle(outcome)
		metrics.RecordContactListCrawlCycle()
		if outcome != "idle" && outcome != "pressure" {
			log.Info("contact_list_crawl_cycle", "outcome", outcome)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(contactCrawlNextDelay(cfg.Interval, outcome)):
		}
	}
}

// A pressure result is returned before the queue, database or relay is
// touched. Recheck that read-only gate while its short grant can still be
// used, but keep the configured interval after every other dispatch.
func contactCrawlNextDelay(interval time.Duration, outcome string) time.Duration {
	if outcome == "pressure" {
		return min(interval, 5*time.Second)
	}
	return interval
}

func dispatchContact(ctx context.Context, process string, st *store.LiveLifecycle, cfg config.IngestorContactCrawlConfig,
	fallback, allow, disabled []string, tls bool, guard *crawlBackoff, a *crawlRecoveryAdmission) string {
	p, err := a.window(time.Now())
	if err != nil {
		return "pressure"
	}
	if err := a.checkSlot(ctx, process); err != nil {
		if errors.Is(err, jobs.ErrContactCrawlImportHalted) {
			return "admission_halted"
		}
		return "admission_busy"
	}
	work, err := st.ClaimContactDispatch(ctx, *p.Tier, cfg.MaxPending, cfg.MaxHops, *p.Maintenance, p.Mutate)
	if err != nil {
		return "claim_error"
	}
	if work.Pubkey == "" {
		return "idle"
	}
	metrics.SetContactListCrawlRunning(true)
	defer metrics.SetContactListCrawlRunning(false)
	fail := func(reason string) string {
		metrics.IncContactListCrawlPubkey(reason)
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		delay := max(cfg.RetryDelay, 30*time.Minute)
		if reason == "transport_limit" {
			delay = max(delay, 6*time.Hour)
		}
		if reason == "no_candidate" {
			delay = max(delay, [...]time.Duration{6, 48, 120, 168, 168}[work.Tier]*time.Hour)
		}
		if st.MarkContactListCrawlFailed(release, work.ContactListCrawlEntry, delay, errors.New(reason)) != nil {
			return "settlement_failed"
		}
		return reason
	}
	if !contactlist.ValidPubkey(work.Pubkey) {
		return fail("invalid_author")
	}
	finite, cancel := context.WithDeadline(ctx, p.ObservedAt.Add(continuousObservationLifetime))
	defer cancel()
	raw, err := st.LatestKind10002Raw(finite, work.Pubkey)
	if err != nil {
		return fail("metadata_error")
	}
	var preferred []string
	if hint := nostr.ParseAndValidate(raw, nostr.Options{}); hint.Valid() && hint.Event.Kind == 10002 && hint.Event.Pubkey == work.Pubkey && !nostr.ParseEventAttributes(hint.Event.ID, hint.Event.Tags).Expired(time.Now().Unix()) {
		preferred = writeRelaysFromKind10002(raw)
	}
	approved := selectContactCrawlRelays(nil, cfg.RelayAllowlist, allow, disabled, tls, len(cfg.RelayAllowlist))
	guard.mu.Lock()
	approved = slices.DeleteFunc(approved, func(url string) bool { return time.Now().Before(guard.relays[url].retryAfter) })
	guard.mu.Unlock()
	limit := min(work.Routes, cfg.MaxRelaysPerPubkey)
	if limit < 1 || len(approved) == 0 {
		return fail("no_route")
	}
	routes := crawlRoutes(preferred, fallback, approved, tls, limit, work.Attempts, work.Tier == 0)
	if len(routes) == 0 {
		return fail("no_route")
	}
	result := fetchCrawlAuthors(finite, guard, map[string][]string{work.Pubkey: routes}, 3)[work.Pubkey]
	if result.capped {
		return fail("transport_limit")
	}
	if result.rejected {
		return fail("invalid_page")
	}
	if !result.complete {
		return fail("partial")
	}
	metrics.RecordContactListCrawlCheck()
	if result.best.event == nil {
		return fail("no_candidate")
	}
	now := time.Now()
	candidate := result.best.event
	attrs := nostr.ParseEventAttributes(candidate.ID, candidate.Tags)
	if attrs.Expired(now.Unix()) {
		return fail("expired")
	}
	if work.Predecessor != "" && crawlEventWins(&nostr.Event{ID: work.Predecessor, CreatedAt: work.PredecessorAt}, candidate) ||
		work.DeferredID != "" && crawlEventWins(&nostr.Event{ID: work.DeferredID, CreatedAt: work.DeferredAt}, candidate) {
		return fail("older_candidate")
	}
	deferObservation := func() string {
		if candidate.ID == work.Predecessor {
			return fail("resource_deferred")
		}
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		if err := st.DeferContactChange(release, work, candidate.ID, candidate.CreatedAt, attrs.ExpiresAt); err != nil {
			return fail("recheck_deferred")
		}
		metrics.IncContactListCrawlPubkey("available_deferred")
		return "available_deferred"
	}
	current, err := a.window(now)
	if err != nil || *current.Tier < work.Tier {
		return deferObservation()
	}
	if *current.Maintenance && work.Tier > 0 && work.Predecessor == "" {
		return deferObservation()
	}
	end := current.ObservedAt.Add(continuousObservationLifetime)
	if finite.Err() != nil || end.Sub(now) < 5*time.Second {
		return deferObservation()
	}
	queueCtx, stop := context.WithDeadline(ctx, end)
	defer stop()
	cooldown := contactRefreshDelay(work.Tier, work.Resident, result.best.event.ID == work.Predecessor)
	if result.best.event.ID == work.Predecessor {
		if err := st.ConfirmContactObservation(queueCtx, work, result.best.event.ID, cooldown); err != nil {
			return fail("recheck_deferred")
		}
		metrics.IncContactListCrawlPubkey("admission_unchanged")
		return "confirmed"
	}
	if !current.Mutate || !p.Mutate || current.Recovery != p.Recovery || current.Recovery && work.Tier != 0 {
		return deferObservation()
	}
	if err := a.handle(queueCtx, process, work, result.best, cooldown, current); err != nil {
		if errors.Is(err, store.ErrContactMutationHeld) {
			return deferObservation()
		}
		if errors.Is(err, jobs.ErrContactCrawlRetirementFull) {
			return fail("retirement_full")
		}
		return fail("admission_deferred")
	}
	metrics.IncContactListCrawlPubkey("queued")
	if depths, err := st.ContactListCrawlDueByHop(ctx); err == nil {
		for i := 0; i <= 4; i++ {
			metrics.SetContactListCrawlQueueDepth(strconv.Itoa(i), float64(depths[i]))
		}
	}
	return "queued"
}

// A failing preferred route must not veto an alternative indefinitely.
// The first pass reserves fallback space. Subsequent passes interleave
// complete fan-out with rotating single-route checks.
func crawlRoutes(preferred, fallback, approved []string, tls bool, limit, attempt int, critical bool) []string {
	all := selectContactCrawlRelays(preferred, fallback, approved, nil, tls, len(approved))
	if len(all) == 0 || limit < 1 {
		return nil
	}
	if attempt > 0 && critical && attempt%2 == 0 {
		return []string{all[(attempt/2-1)%len(all)]}
	}
	if attempt > 0 && limit == 1 {
		return []string{all[(attempt-1)%len(all)]}
	}
	routes := all[:min(len(all), limit)]
	if len(routes) == limit && limit > 1 {
		for _, url := range selectContactCrawlRelays(nil, fallback, approved, nil, tls, len(approved)) {
			if !slices.Contains(routes[:limit-1], url) {
				routes[limit-1] = url
				break
			}
		}
	}
	return routes
}

// Bound maintenance demand as the frontier fills. Fifteen seconds separate
// starts. Budget four turns per resident for a full stable refresh cycle
// beyond the first hop, prioritizing direct links eight to one. These are
// due times. The independent durable/network gates still own execution.
func contactRefreshDelay(tier, resident int, stable bool) time.Duration {
	if tier == 0 {
		return 12 * time.Hour
	}
	base := [...]time.Duration{0, 48, 120, 336, 720}[tier] * time.Hour
	floor := time.Duration(resident) * 30 * time.Second
	if tier == 1 {
		floor /= 8
	}
	delay := max(base, floor)
	if stable {
		delay *= 2
	}
	return delay
}
