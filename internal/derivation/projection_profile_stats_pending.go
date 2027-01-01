package derivation

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

const markProfileStatsSQL = `
		INSERT INTO pending_profile_stats_recomputes (pubkey)
		SELECT unnest($1::text[])
		ON CONFLICT (pubkey) DO UPDATE
		SET marked_at = GREATEST(clock_timestamp(), pending_profile_stats_recomputes.marked_at + interval '1 microsecond')
		WHERE pending_profile_stats_recomputes.claim_token IS NOT NULL
	`

// MarkProfileStatsDirty replaces the in-bundle ProjectProfilePublicStats
// and ProjectProfileDiscoveryStats calls with a cheap upsert into
// pending_profile_stats_recomputes for every pubkey whose profile-stats
// rows are affected by this event.
//
// Historically both projections did expensive per-pubkey aggregates on
// hot pubkeys (full COUNT(*) rebuilds for public stats; multi-table
// window scans + unbounded MAX(created_at) UNION for discovery). With
// WORKER_INCREMENTAL_* defaults on, the sweeper skips the public-stats
// rebuild entirely and rolls discovery scores from
// author_hourly_activity / follower_gain_events /
// profile_discovery_recent_activity. The mark-and-sweep path remains so
// bursts still coalesce and the flag-off / rebuild escape hatches keep
// working.
//
// The new design: the bundle does a cheap upsert into
// pending_profile_stats_recomputes for each affected pubkey.
// DrainPendingProfileStatsBatch runs both projections per dirty pubkey
// out-of-band, naturally coalescing bursts (N events affecting the
// same pubkey collapse into a single recompute per sweeper cycle).
//
// A pending, unclaimed row already represents all source changes up to
// its next rebuild. Preserve its queue position. A claimed row must
// advance marked_at so the finalizer leaves a follow-up rebuild, even if
// a slow producer or clock adjustment would otherwise repeat a timestamp.
//
// The row-level lock taken by ON CONFLICT DO UPDATE is held only for
// this single-statement transaction (autocommit via pool.Exec), so
// concurrent producers contend for at most a few hundred microseconds
// per upsert. The sweeper-vs-producer row-lock chain that the previous
// "claim+delete in long tx" design produced is gone in this layout
// because the sweeper holds the row lock only for the brief phase-1
// claim transaction.
//
// Affected-pubkey semantics: we use the discovery-stats affected set,
// which is a superset of public-stats (event author plus referenced
// pubkeys for replies / reposts / reactions / zaps / contact-list
// follows). The sweeper recomputes both projections per dirty pubkey;
// for pubkeys that are only discovery-affected (e.g., zap receivers)
// the public_stats recompute will produce an unchanged row, which is
// harmless and the cost is bounded.
//
// Skips events whose source row no longer exists (e.g., deleted
// between enqueue and dispatch); the bundle should not dead-letter
// on this.
func (h *Handlers) MarkProfileStatsDirty(ctx context.Context, eventID string) error {
	if h == nil || h.pool == nil {
		return fmt.Errorf("handlers are not initialized")
	}
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return fmt.Errorf("event id is required")
	}

	var kind int
	if err := h.pool.QueryRow(ctx, `
		SELECT kind
		FROM events
		WHERE id = $1
	`, eventID).Scan(&kind); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return fmt.Errorf("load event for profile stats dirty marking: %w", err)
	}
	// kind=3 contact-list rewrites are already dirty-marked inside
	// ProjectContactListsLatest (author + previous followed + new
	// contacts) in the same derive bundle. Re-marking here would only
	// bump marked_at again — amplifying pending-table UPDATE churn and
	// autovacuum pressure — without expanding the affected set.
	if kind == 3 {
		return nil
	}
	// Discovery and public-stat recomputes only change for notes, media,
	// reposts, reactions, and zaps. Kind 1059 (and metadata, lists, wraps)
	// must not enqueue the signing key.
	if !profileStatsDirtyKind(kind) {
		return nil
	}
	tags, err := h.loadEventTags(ctx, eventID)
	if err != nil {
		return err
	}
	references := deriveEventReferences(eventID, tags)

	// affectedProfileDiscoveryPubkeysTx requires a tx, so we open a
	// short read-only one. The queries are simple lookups against
	// reply_count_contributions / repost_events / reaction_events /
	// follower_edges by source_event_id, which are cheap and bounded.
	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin profile stats dirty-marking tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	pubkeys, err := h.affectedProfileDiscoveryPubkeysTx(ctx, tx, eventID, kind, references, tags)
	if err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit profile stats dirty-marking tx: %w", err)
	}
	if len(pubkeys) == 0 {
		return nil
	}

	tag, err := h.pool.Exec(ctx, markProfileStatsSQL, pubkeys)
	if err != nil {
		return fmt.Errorf("mark profile stats dirty: %w", err)
	}
	metrics.ObserveProfileDirtyRows("event", tag.RowsAffected())
	return nil
}

// profileStatsClaimCandidateWindow caps the candidate-row scan inside
// the phase-1 claim query. See author_analytics' equivalent constant
// for rationale.
const profileStatsClaimCandidateWindow = 32

// profileStatsClaimLease bounds how long a claim is honored before
// other sweeper goroutines can steal the pubkey back. See
// authorAnalyticsClaimLease for rationale.
const profileStatsClaimLease = 5 * time.Minute

// DrainPendingProfileStatsBatch processes up to limit dirty pubkeys
// from pending_profile_stats_recomputes using the same 3-phase
// claim/rebuild/cleanup pattern as DrainPendingAuthorAnalyticsBatch.
// See that function's doc comment for the full rationale.
//
// The claim checks current contention on the locks needed by the rebuild.
// The rebuild reacquires the locks. If a writer reached them between
// transactions, release this claim and retry on the next sweep.
func (h *Handlers) DrainPendingProfileStatsBatch(ctx context.Context, limit int) (int, error) {
	if h == nil || h.pool == nil {
		return 0, fmt.Errorf("handlers are not initialized")
	}
	if limit <= 0 {
		return 0, nil
	}
	if saturated, err := h.databaseSaturated(ctx); err == nil && saturated {
		return 0, nil
	}

	processed := 0
	var firstErr error
	var deferred []string
	for i := 0; i < limit; i++ {
		if err := ctx.Err(); err != nil {
			return processed, err
		}
		claim, ok, err := h.claimPendingProfileStatsPubkey(ctx, deferred)
		if err != nil {
			return processed, errors.Join(firstErr, err)
		}
		if !ok {
			break
		}
		retry, err := h.processPendingProfileStatsClaim(ctx, claim)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if retry {
			// Give other pubkeys a turn even if the lock is released before
			// the next claim. A busy claim cannot make this batch spin.
			deferred = append(deferred, claim.pubkey)
			continue
		}
		processed++
	}
	return processed, firstErr
}

type pendingProfileStatsClaim struct {
	pubkey, token string
	markedAt      time.Time
}

// processPendingProfileStatsClaim reports whether a known busy lock deferred
// this pubkey. The rebuild's busy path returns before any projection writes.
func (h *Handlers) processPendingProfileStatsClaim(ctx context.Context, claim pendingProfileStatsClaim) (bool, error) {
	started := time.Now()
	outcome := "completed"
	defer func() { metrics.ObserveProfileStatsClaim(outcome, time.Since(started)) }()
	if rebuildErr := h.rebuildClaimedProfileStatsPubkey(ctx, claim.pubkey); rebuildErr != nil {
		if profileStatsCheckViolation(rebuildErr) {
			// Do not spin on a deterministic failure at the head of the queue.
			outcome = "constraint"
			return false, fmt.Errorf("rebuild profile stats for %s: %w", claim.pubkey, rebuildErr)
		}
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		releaseErr := h.releasePendingProfileStatsClaim(releaseCtx, claim.pubkey, claim.token)
		if errors.Is(rebuildErr, errProfileStatsLockBusy) && releaseErr == nil {
			outcome = "contention_retry"
			return true, nil
		}
		outcome = "error"
		return false, errors.Join(fmt.Errorf("rebuild profile stats for %s: %w", claim.pubkey, rebuildErr), releaseErr)
	}

	if err := h.finalizePendingProfileStatsClaim(ctx, claim.pubkey, claim.token, claim.markedAt); err != nil {
		outcome = "error"
		return false, fmt.Errorf("finalize profile stats claim for %s: %w", claim.pubkey, err)
	}
	return false, nil
}

// claimPendingProfileStatsPubkey runs the phase-1 claim transaction.
// Mirrors claimPendingAuthorAnalyticsPubkey; see that function for
// the rationale on each CTE stage.
func (h *Handlers) claimPendingProfileStatsPubkey(ctx context.Context, deferred []string) (pendingProfileStatsClaim, bool, error) {
	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return pendingProfileStatsClaim{}, false, fmt.Errorf("begin profile stats claim tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var claim pendingProfileStatsClaim
	var reclaimed bool
	err = tx.QueryRow(ctx, `
		WITH candidates AS (
			SELECT p.pubkey, p.marked_at, p.requires_public_stats, p.claimed_at IS NOT NULL AS reclaimed
			FROM pending_profile_stats_recomputes p
			LEFT JOIN profile_discovery_stats s ON s.pubkey = p.pubkey
			WHERE (p.claimed_at IS NULL OR p.claimed_at < now() - $3::interval)
			  AND NOT (p.pubkey = ANY(COALESCE($8::text[], ARRAY[]::text[])))
			  AND (
			    $4::float8 <= 0
			    OR s.pubkey IS NULL
			    OR p.requires_public_stats
			    OR s.projected_at < now() - make_interval(secs => $4::float8)
			  )
			ORDER BY p.marked_at ASC, p.pubkey ASC
			FOR UPDATE OF p SKIP LOCKED
			LIMIT $1
		),
		locked AS (
			SELECT pubkey, marked_at, reclaimed
			FROM candidates
			WHERE CASE
			    WHEN NOT (CASE WHEN requires_public_stats OR NOT $6::boolean
			                    THEN pg_try_advisory_xact_lock($7::integer, profile_follower_lock_stripe(pubkey))
			                    ELSE true END) THEN false
			    WHEN NOT pg_try_advisory_xact_lock(hashtextextended(pubkey, 0) # hashtextextended($2, 1)) THEN false
			    ELSE pg_try_advisory_xact_lock(hashtextextended(pubkey, 0) # hashtextextended($5, 1))
			END
			LIMIT 1
		)
		UPDATE pending_profile_stats_recomputes p
		SET claimed_at = now(),
		    claim_token = gen_random_uuid()
		FROM locked l
		WHERE p.pubkey = l.pubkey
		RETURNING p.pubkey, p.claim_token::text, l.marked_at, l.reclaimed
	`,
		profileStatsClaimCandidateWindow,
		pubkeyLockNamespaceProfilePublicStats,
		profileStatsClaimLease,
		h.sweeperRefreshGap.Seconds(),
		pubkeyLockNamespaceProfileDiscoveryStats,
		h.incrementalProfilePublicStats,
		followerStatsLockNamespace,
		deferred,
	).Scan(&claim.pubkey, &claim.token, &claim.markedAt, &reclaimed)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return pendingProfileStatsClaim{}, false, nil
		}
		return pendingProfileStatsClaim{}, false, fmt.Errorf("claim pending profile stats pubkey: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return pendingProfileStatsClaim{}, false, fmt.Errorf("commit profile stats claim tx: %w", err)
	}
	if reclaimed {
		metrics.IncProfileStatsExpiredClaim()
	}
	return claim, true, nil
}

// errProfileStatsLockBusy means another transaction holds this pubkey's
// discovery, public-stats, or follower stripe lock. The rebuild has
// made no projection writes, so the sweeper can release just its token.
var errProfileStatsLockBusy = errors.New("profile stats pubkey lock is busy")

// profileStatsCheckViolation reports a Postgres check-constraint failure
// anywhere in the rebuild error chain. Those failures repeat until the
// stored counters change, so the sweeper keeps the claim leased.
func profileStatsCheckViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23514"
}

// rebuildClaimedProfileStatsPubkey runs the phase-2 rebuild
// transaction, performing both projections under a single tx. The
// locks the projection helpers take are reserved with try-lock first.
// Those helpers then call the blocking form, which succeeds immediately
// in this transaction. A busy lock returns errProfileStatsLockBusy
// before any writes.
func (h *Handlers) rebuildClaimedProfileStatsPubkey(ctx context.Context, pubkey string) error {
	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin profile stats rebuild tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if !h.crawlAdmission {
		if err := setSweeperStatementTimeout(ctx, tx); err != nil {
			return err
		}
	}
	var forcePublicStats bool
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE((
			SELECT requires_public_stats FROM pending_profile_stats_recomputes WHERE pubkey = $1
		), false)
	`, pubkey).Scan(&forcePublicStats); err != nil {
		return fmt.Errorf("read public stats repair status: %w", err)
	}
	needed, err := pubkeyNeedsProjectionRebuild(ctx, tx, pubkey)
	if err != nil {
		return err
	}
	if !needed && !forcePublicStats {
		// Nothing to aggregate, including a gift-wrap-only key. Drop a
		// leftover discovery score so a rescore still removes a phantom
		// row, without running the window scans.
		if _, err := tx.Exec(ctx, `DELETE FROM profile_discovery_stats WHERE pubkey = $1`, pubkey); err != nil {
			return fmt.Errorf("delete projectionless profile discovery row: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit skipped profile stats rebuild: %w", err)
		}
		return nil
	}

	// Reserve the locks this rebuild will take. pg_advisory_xact_lock waits
	// inside the 45s statement timeout, and a derive bundle can hold
	// profile_discovery_stats until its multi-pubkey transaction commits.
	// Try-lock fails immediately so the caller can defer this pubkey.
	if forcePublicStats || !h.incrementalProfilePublicStats {
		locked, err := tryLockFollowerStatsTarget(ctx, tx, pubkey)
		if err != nil {
			return err
		}
		if !locked {
			return errProfileStatsLockBusy
		}
		locked, err = tryLockPubkeyForWriteTx(ctx, tx, pubkey, pubkeyLockNamespaceProfilePublicStats)
		if err != nil {
			return err
		}
		if !locked {
			return errProfileStatsLockBusy
		}
	}
	locked, err := tryLockPubkeyForWriteTx(ctx, tx, pubkey, pubkeyLockNamespaceProfileDiscoveryStats)
	if err != nil {
		return err
	}
	if !locked {
		return errProfileStatsLockBusy
	}

	// When incremental profile_public_stats is enabled, note/reply/follower
	// counters are maintained with O(1) deltas in the derive bundle. The
	// sweeper only needs to refresh discovery stats. Keeping the full
	// public-stats recompute available when the flag is off preserves the
	// previous behavior and the rebuild/reconciliation escape hatch.
	if !h.incrementalProfilePublicStats {
		if err := h.projectProfilePublicStatsForPubkeysTx(ctx, tx, []string{pubkey}, nil); err != nil {
			return fmt.Errorf("rebuild profile public stats: %w", err)
		}
	} else if forcePublicStats {
		if err := h.repairFollowerStatsTx(ctx, tx, pubkey); err != nil {
			return err
		}
	}

	writeVersion, err := resolveDerivationWriteVersion(
		ctx,
		tx,
		DerivationProfileDiscoveryStats,
		ProfileDiscoveryStatsVersion,
		"Project per-profile discovery counters and rolling scores",
		nil,
	)
	if err != nil {
		return fmt.Errorf("resolve profile discovery stats version: %w", err)
	}
	if err := h.refreshProfileDiscoveryStatsTx(ctx, tx, pubkey, writeVersion, time.Now().UTC().Unix()); err != nil {
		return fmt.Errorf("rebuild profile discovery stats: %w", err)
	}
	if err := h.refreshProfileGraphStatsTx(ctx, tx, pubkey); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// finalizePendingProfileStatsClaim runs the phase-3 cleanup. See
// finalizePendingAuthorAnalyticsClaim for the CAS rationale.
func (h *Handlers) finalizePendingProfileStatsClaim(ctx context.Context, pubkey, claimToken string, markedAt time.Time) error {
	tag, err := h.pool.Exec(ctx, `
		DELETE FROM pending_profile_stats_recomputes
		WHERE pubkey = $1
		  AND claim_token::text = $2
		  AND marked_at = $3
	`, pubkey, claimToken, markedAt)
	if err != nil {
		return fmt.Errorf("finalize delete: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	if _, err := h.pool.Exec(ctx, `
		UPDATE pending_profile_stats_recomputes
		SET claimed_at = NULL,
		    claim_token = NULL
		WHERE pubkey = $1 AND claim_token::text = $2
	`, pubkey, claimToken); err != nil {
		return fmt.Errorf("clear claim after no-op finalize: %w", err)
	}
	return nil
}

// releasePendingProfileStatsClaim is called when the rebuild fails;
// see releasePendingAuthorAnalyticsClaim for the rationale.
func (h *Handlers) releasePendingProfileStatsClaim(ctx context.Context, pubkey, claimToken string) error {
	if _, err := h.pool.Exec(ctx, `
		UPDATE pending_profile_stats_recomputes
		SET claimed_at = NULL,
		    claim_token = NULL
		WHERE pubkey = $1 AND claim_token::text = $2
	`, pubkey, claimToken); err != nil {
		return fmt.Errorf("release pending profile stats claim: %w", err)
	}
	return nil
}

// profileDiscoveryServingWindow mirrors the widest window the profile
// discovery read queries serve (30d): rows whose recent_activity_at is
// older than this can never appear in a trending/rising list, so
// re-scoring them is wasted work.
const profileDiscoveryServingWindow = 30 * 24 * time.Hour

// EnqueueStaleProfileDiscoveryRescores marks window-eligible profiles whose
// discovery scores have not been recomputed for staleAfter as dirty, so the
// profile-stats sweeper re-scores them with the current formula.
//
// Why this exists: scores are otherwise recomputed only when a new event
// dirty-marks the pubkey. A profile that goes quiet keeps its last stored
// score for as long as it stays inside the serving window — the score's
// built-in freshness decay never re-applies, and scoring-formula changes
// (derivation version bumps) never reach rows nobody touches. In production
// this left hundreds of thousands of rows ranked by formulas several
// versions old, with bot accounts pinned to the top of "Up and coming" by
// scores from weeks earlier. A row still inside its freshness window is
// queued immediately when its derivation_version is behind the binary, and
// those rows are ordered ahead of merely-stale ones so a formula change
// reaches the profiles currently on the page first.
//
// ON CONFLICT DO NOTHING (unlike MarkProfileStatsDirty's DO UPDATE):
// a row already pending will be recomputed anyway, and bumping marked_at
// here would interfere with the sweeper's re-mark CAS for no benefit.
func (h *Handlers) EnqueueStaleProfileDiscoveryRescores(
	ctx context.Context,
	staleAfter time.Duration,
	limit int,
) (int64, error) {
	if h == nil || h.pool == nil {
		return 0, fmt.Errorf("handlers are not initialized")
	}
	if staleAfter <= 0 || limit <= 0 {
		return 0, nil
	}
	tag, err := h.pool.Exec(ctx, `
		INSERT INTO pending_profile_stats_recomputes (pubkey)
		SELECT pubkey
		FROM profile_discovery_stats
		WHERE recent_activity_at IS NOT NULL
		  AND recent_activity_at >= extract(epoch FROM now() - make_interval(secs => $1::bigint))::bigint
		  AND (
			last_scored_at < now() - make_interval(secs => $2::bigint)
			OR derivation_version < $4
		  )
		ORDER BY derivation_version ASC,
			GREATEST(score_24h, score_7d, score_30d, rising_score_24h, rising_score_7d, rising_score_30d) DESC,
			last_scored_at ASC
		LIMIT $3
		ON CONFLICT (pubkey) DO NOTHING
	`,
		int64(profileDiscoveryServingWindow.Seconds()),
		int64(staleAfter.Seconds()),
		limit,
		ProfileDiscoveryStatsVersion,
	)
	if err != nil {
		return 0, fmt.Errorf("enqueue stale profile discovery rescores: %w", err)
	}
	metrics.ObserveProfileDirtyRows("discovery_rescore", tag.RowsAffected())
	return tag.RowsAffected(), nil
}

// PendingProfileStatsBacklog returns the depth of the dirty queue and
// the age of its oldest row. Exposed for metrics / admin observability.
func (h *Handlers) PendingProfileStatsBacklog(ctx context.Context) (int64, float64, error) {
	return h.pendingRecomputeBacklog(ctx, `
		SELECT count(*), min(marked_at)
		FROM pending_profile_stats_recomputes
	`)
}
