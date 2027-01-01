package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/contactlist"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

func processCrawlWithControl(ctx context.Context, events *store.PostgresStore, handlers *derivation.Handlers, claim jobs.Job, dir string) error {
	var input jobs.ContactCrawlImportPayload
	if err := json.Unmarshal(claim.Payload, &input); err != nil {
		return fmt.Errorf("decode first-import reservation: %w", err)
	}
	var plan derivation.ContactCrawlProfileStatsPlan
	settleUnused := func(reason string) error {
		err := events.SettleUnusedContactCrawlImport(ctx, claim, input, reason, plan.Repair)
		if errors.Is(err, jobs.ErrJobNotOwned) || errors.Is(err, store.ErrLifecycleGeneration) {
			return nil
		}
		return err
	}
	// The lifetime is fixed at dispatch, even if the worker restarts or the
	// ingestor issues another lease. Expiration settles unused work.
	if !input.ValidUntil.After(time.Now()) {
		metrics.IncContactListCrawlPubkey("admission_expired")
		return settleUnused("expired")
	}
	ctx, cancel := context.WithDeadline(ctx, input.ValidUntil)
	defer cancel()

	var compact bytes.Buffer
	if len(input.Event) > 2*jobs.ContactCrawlImportMaxBytes || json.Compact(&compact, input.Event) != nil || compact.Len() > jobs.ContactCrawlImportMaxBytes {
		metrics.IncContactListCrawlPubkey("admission_over_budget")
		return settleUnused("payload_budget")
	}
	result := nostr.ValidateContactList(compact.Bytes(), nostr.Options{})
	if !result.Valid() || result.Event.Kind != 3 || input.Author != result.Event.Pubkey || input.ClaimToken == "" || input.Cooldown <= 0 {
		return fmt.Errorf("first-import reservation contains an invalid contact event")
	}
	if err := input.CheckRefreshGrant(result.Event.ID, time.Now()); err != nil {
		return err
	}
	var refreshPredecessor string
	if input.RefreshGrant != nil {
		refreshPredecessor = input.RefreshGrant.PredecessorEventID
	}
	if nostr.ParseEventAttributes(result.Event.ID, result.Event.Tags).Expired(time.Now().Unix()) {
		metrics.IncContactListCrawlPubkey("admission_expired")
		return settleUnused("expired")
	}
	event := model.Event{
		ID: result.Event.ID, Pubkey: result.Event.Pubkey, Kind: result.Event.Kind,
		CreatedAt: result.Event.CreatedAt, Sig: result.Event.Sig, Content: result.Event.Content,
		RawJSON: result.RawJSON, FirstSeenAt: input.ObservedAt,
	}

	var control func() bool
	if dir != "" {
		control = func() bool { return workerGraphAllowed(dir, input, time.Now()) }
		if !control() {
			return settleUnused("pressure_revoked")
		}
	}
	checked := false
	mark := func(ctx context.Context, tx pgx.Tx) error {
		err := store.MarkContactListFirstImportFetchedTx(ctx, tx, store.ContactListCrawlEntry{
			Pubkey: input.Author, Token: input.ClaimToken,
		}, event.ID, input.Cooldown)
		checked = err == nil
		return err
	}
	persisted, err := events.InsertCrawledContactList(ctx, claim, event, result.Event.Tags, input.Relay,
		store.ContactCrawlImportWork{
			CriticalRecovery: input.CriticalRecovery, MutationToken: input.ClaimToken, Control: control, Authority: store.LifecycleProposalRef{Generation: input.LifecycleGeneration, Digest: input.LifecycleDigest},
			MaxWALBytes:          input.MaxWALBytes,
			WALStartLSN:          input.WALStartLSN,
			RefreshPredecessorID: refreshPredecessor,
			RetirementWALBytes:   input.RetirementWALBytes,
			Preflight: func(ctx context.Context, tx pgx.Tx, previous []string) error {
				var err error
				if input.Refresh {
					plan, err = handlers.CheckContactCrawlRefreshTx(ctx, tx, event, result.Event.Tags, previous)
				} else {
					plan, err = handlers.CheckContactCrawlFirstImportTx(ctx, tx, event, result.Event.Tags)
				}
				return err
			},
			Project: func(ctx context.Context, tx pgx.Tx, _ string, _ []string) error {
				derive := handlers.DeriveContactCrawlFirstImportTx
				if input.Refresh {
					derive = handlers.DeriveContactCrawlRefreshTx
				}
				if err := derive(ctx, tx, event, result.Event.Tags, plan); err != nil {
					return err
				}
				return mark(ctx, tx)
			},
			MarkCurrent: mark,
		})
	if persisted {
		metrics.IncContactListCrawlPubkey("admission_projected")
		metrics.RecordContactListCrawlCheck()
	}
	// A physical WAL brake takes precedence over a logical deferral. It
	// can fire on abort or after a successful commit due to other writers.
	if errors.Is(err, store.ErrContactCrawlWALBudget) {
		metrics.IncContactListCrawlPubkey("admission_wal_stop")
		return err
	}
	// These server errors abort the transaction. Unknown settlement,
	// interrupted connections and WAL brakes stay hard stops.
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == "55P03" || pgErr.Code == "57014" || pgErr.Code == "40P01") {
		metrics.IncContactListCrawlPubkey("admission_deferred")
		return settleUnused("database_pressure")
	}
	if errors.Is(err, store.ErrContactExecutionTimeout) {
		return settleUnused("execution_timeout")
	}
	if errors.Is(err, store.ErrContactMutationHeld) {
		return settleUnused("pressure_revoked")
	}
	if errors.Is(err, derivation.ErrContactCrawlHistoryBudget) {
		metrics.IncContactListCrawlPubkey("admission_history_over_budget")
		return settleUnused("history_budget")
	}
	if errors.Is(err, derivation.ErrContactCrawlImportDeferred) || errors.Is(err, jobs.ErrContactCrawlRetirementFull) || errors.Is(err, jobs.ErrJobNotOwned) || errors.Is(err, store.ErrContactCrawlLeaseLost) || errors.Is(err, store.ErrLifecycleGeneration) {
		metrics.IncContactListCrawlPubkey("admission_deferred")
		return settleUnused("resource_deferred")
	}
	if err != nil {
		metrics.IncContactListCrawlPubkey("admission_failed")
		return err
	}
	if !persisted && checked {
		metrics.IncContactListCrawlPubkey("admission_unchanged")
		metrics.RecordContactListCrawlCheck()
	} else if !persisted {
		metrics.IncContactListCrawlPubkey("admission_deferred")
		return settleUnused("precondition_changed")
	}
	return nil
}

// Both observations come from the same read-only host mount. Use the
// original job deadline even when a later lease has been issued.
func workerGraphAllowed(dir string, in jobs.ContactCrawlImportPayload, now time.Time) bool {
	graph, ok := workerGraphWindow(dir, now)
	return ok && graph.Recovery == in.CriticalRecovery && (!graph.Recovery || *graph.Tier == 0) && graph.Epoch == in.GraphEpoch && graph.MountID == in.GraphMount && graph.PGSystemID == in.GraphPG &&
		graph.Generation == in.LifecycleGeneration && graph.Digest == in.LifecycleDigest && in.GraphTier != nil &&
		*in.GraphTier >= 0 && *graph.Tier >= *in.GraphTier && (!*graph.Maintenance || *in.GraphTier == 0 || in.Refresh) && now.Before(in.ValidUntil)
}

func workerGraphWindow(dir string, now time.Time) (contactlist.GraphPressure, bool) {
	graph, withheld := workerGraphAdmission(dir, now)
	return graph, withheld == ""
}

// workerGraphAdmission returns a stable, low-cardinality reason when authority
// is unavailable. Graph mutations and retirement use the same lease checks.
func workerGraphAdmission(dir string, now time.Time) (contactlist.GraphPressure, string) {
	var graph contactlist.GraphPressure
	var live contactlist.Lease
	if _, err := contactlist.ReadControl(filepath.Join(dir, "admission.json"), &live); err != nil {
		return graph, "live_lease_unavailable"
	}
	if _, err := contactlist.ReadControl(filepath.Join(dir, "graph.json"), &graph); err != nil {
		return graph, "graph_lease_unavailable"
	}
	if live.Allow == nil || !*live.Allow {
		return graph, "live_pressure_hold"
	}
	if graph.Allow == nil || !*graph.Allow || !graph.Mutate {
		return graph, "graph_mutation_hold"
	}
	fresh := func(l contactlist.Lease) bool {
		return !l.ObservedAt.After(now) && now.Sub(l.ObservedAt) < 15*time.Second
	}
	if !fresh(live) || !fresh(graph.Lease) {
		return graph, "lease_not_fresh"
	}
	if live.Epoch == "" || live.MountID == "" || live.PGSystemID == "" ||
		graph.Epoch != live.Epoch || graph.PGSystemID != live.PGSystemID || graph.MountID != live.MountID ||
		graph.Generation == 0 || len(graph.Digest) != 64 || graph.Tier == nil ||
		*graph.Tier < 0 || *graph.Tier > 4 || graph.Maintenance == nil {
		return graph, "lease_identity_mismatch"
	}
	return graph, ""
}

// Maintenance is opt-in even when acquisition is active. The original
// window bounds the entire serial batch after a completed normal retention drain.
func retireContactAfterDrain(ctx context.Context, st *store.PostgresStore, dir string, cfg config.WorkerConfig, age, grace time.Time) (retention.CrawlRetirementResult, string, error) {
	pin := cfg.Shared.LifecyclePin
	var withheld string
	read := func(now time.Time) (contactlist.GraphPressure, bool, bool) {
		grant, reason := workerGraphAdmission(dir, now)
		withheld = reason
		if reason != "" {
			return grant, false, false
		}
		if grant.Recovery || !grant.RetireUnspent {
			withheld = "retirement_disabled"
			return grant, false, true
		}
		if grant.Epoch != cfg.DatasetEpoch || grant.MountID != cfg.AdmissionMountID ||
			grant.PGSystemID != cfg.AdmissionPGSystemID || grant.Digest != pin {
			withheld = "retirement_identity_mismatch"
			return grant, false, true
		}
		if grant.ObservedAt.Add(15*time.Second).Sub(now) < 5*time.Second {
			withheld = "lease_too_short"
			return grant, false, false
		}
		return grant, true, false
	}
	start := time.Now()
	if _, _, disabled := read(start); disabled {
		return retention.CrawlRetirementResult{}, withheld, nil
	}
	// A temporary hold at drain completion need not waste the whole hourly
	// opportunity. Wait here only before reserving any durable resources.
	deadline := start.Add(min(90*time.Second, cfg.ReplaceableRetention.RunInterval/10))
	next, err := st.NextContactRetirementWindow(ctx, age, grace)
	if err != nil {
		return retention.CrawlRetirementResult{}, "candidate_read_failed", err
	}
	if next.IsZero() {
		return retention.CrawlRetirementResult{}, "", nil
	}
	if !next.Before(deadline) {
		return retention.CrawlRetirementResult{}, "hourly_cooldown", nil
	}
	grant, ok := waitForContactRetirement(ctx, next, deadline, 2*time.Second, read)
	if !ok {
		if ctx.Err() != nil {
			withheld = "canceled"
		} else if time.Now().Before(next) {
			withheld = "hourly_cooldown"
		} else if withheld == "" {
			withheld = "window_elapsed"
		}
		return retention.CrawlRetirementResult{}, withheld, nil
	}
	until := grant.ObservedAt.Add(15 * time.Second)
	allowed := func() bool {
		g, ok := workerGraphWindow(dir, time.Now())
		return ok && !g.Recovery && g.RetireUnspent && g.Generation == grant.Generation && g.Digest == pin && g.Epoch == grant.Epoch && g.PGSystemID == grant.PGSystemID && g.MountID == grant.MountID
	}
	admitted, err := st.ReserveContactRetirementWindow(ctx, store.LifecycleProposalRef{Generation: grant.Generation, Digest: pin})
	if err != nil || !admitted {
		return retention.CrawlRetirementResult{}, "hourly_reservation_withheld", err
	}
	result, err := retireContactBatch(until, allowed, func() (retention.CrawlRetirementResult, error) {
		return st.RetireDueContact(ctx, age, grace, until, grant.Generation, pin, allowed)
	})
	if err != nil || result.Deleted {
		return result, "", err
	}
	return result, "no_settlement_in_reserved_window", nil
}

// waitForContactRetirement uses each sample only to decide whether to start.
// Once it returns a grant, the caller keeps that grant's original expiry.
func waitForContactRetirement(ctx context.Context, next, deadline time.Time, interval time.Duration,
	read func(time.Time) (grant contactlist.GraphPressure, ready, disabled bool)) (contactlist.GraphPressure, bool) {
	for now := time.Now(); ctx.Err() == nil && now.Before(deadline); now = time.Now() {
		grant, ready, disabled := read(now)
		if ready && !now.Before(next) && ctx.Err() == nil && time.Now().Before(deadline) {
			return grant, true
		}
		delay := min(interval, time.Until(deadline))
		if disabled || delay <= 0 || !next.Before(deadline) {
			break
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return contactlist.GraphPressure{}, false
		case <-timer.C:
		}
	}
	return contactlist.GraphPressure{}, false
}

// At most 4 separate prepaid 32 MiB reservations per completed hourly drain.
// Never renew the original lease mid-batch, pool unused credit, or continue
// past an uncertain settlement. Each claim and delete rechecks authority.
func retireContactBatch(until time.Time, allowed func() bool, next func() (retention.CrawlRetirementResult, error)) (retention.CrawlRetirementResult, error) {
	var total retention.CrawlRetirementResult
	for range 4 {
		if time.Until(until) < 5*time.Second || !allowed() {
			break
		}
		r, err := next()
		if r.Deleted {
			total.Deleted = true
			total.Settled++
		}
		total.WALBytes += r.WALBytes
		total.ChildBytes += r.ChildBytes
		total.ChildRows += r.ChildRows
		total.Trimmed += r.Trimmed
		if err != nil || !r.Deleted {
			return total, err
		}
	}
	return total, nil
}
