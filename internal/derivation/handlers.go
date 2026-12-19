package derivation

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
)

type derivationDB interface {
	Begin(context.Context) (pgx.Tx, error)
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

type surfaceLifecycleRehearsal interface {
	OwnsPool(*pgxpool.Pool) bool
	ProjectSurface(context.Context, string, func(context.Context, pgx.Tx, string) error) error
}

// SurfaceLifecycleAuthority resolves a projection against the deployment
// generation held by the writer's transaction.
type SurfaceLifecycleAuthority interface {
	FenceOptionalSurface(context.Context, pgx.Tx, string, lifecycle.Feature) (bool, error)
}

type Handlers struct {
	pool                      derivationDB
	primaryPool               *pgxpool.Pool
	historicalMaintenancePool *pgxpool.Pool
	meili                     MeilisearchSyncer
	lifecyclePreview          lifecycle.Effective
	surfaceAuthority          SurfaceLifecycleAuthority
	surfaceRehearsal          surfaceLifecycleRehearsal
	reportCustody             reportEvidenceRehearsal
	durableReportCustody      bool

	// Scoped crawl admission forbids work that leaves the transaction.
	// First import also suppresses notifications and rebuilds only the
	// profiles whose baselines require the bounded repair path.
	crawlAdmission     bool
	firstImport        bool
	firstImportRebuild []string
	// authorAnalyticsWindows is the per-instance window_days list the live
	// author-analytics sweeper rebuilds. Empty means use the package default.
	authorAnalyticsWindows []int
	// incrementalProfilePublicStats maintains note/reply/follower counters
	// with O(1) deltas instead of full COUNT(*) recomputes.
	incrementalProfilePublicStats bool
	// incrementalAuthorActivityDaily maintains author_activity_daily (and
	// fine-grained daily helpers) with O(1) deltas instead of multi-CTE
	// full-window rebuilds.
	incrementalAuthorActivityDaily bool
	// incrementalWindowedRollups rolls topics/media/hourly windows from the
	// fine-grained daily tables instead of scanning raw event tables.
	incrementalWindowedRollups bool
	// incrementalProfileDiscoveryStats rolls profile_discovery_stats 24h/7d
	// windows from author_activity_daily / author_hourly_activity /
	// follower_gain_events instead of rescanning raw engagement tables.
	incrementalProfileDiscoveryStats bool
	// engagementWeighting controls trust-graph weighting of note discovery
	// trending scores. Zero value keeps uniform per-engager weights.
	engagementWeighting EngagementWeightingOptions
	// reconcileCooldown remembers pubkeys whose full recompute failed so the
	// next hourly sample does not spend another statement_timeout on them.
	reconcileCooldown *reconcileCooldown
	// sweeperRefreshGap keeps the profile-stats and author-analytics sweepers
	// from rescoring a pubkey that was rebuilt inside the gap. Zero claims
	// every dirty pubkey immediately, which tests rely on.
	sweeperRefreshGap time.Duration
}

type reportEvidenceRehearsal interface {
	OwnsPool(*pgxpool.Pool) bool
	ProtectReportSource(context.Context, pgx.Tx, string) error
}

// WithReportEvidenceRehearsal binds the real report projector to custody in
// the same disposable database. Legacy serving roles do not install it.
func (h *Handlers) WithReportEvidenceRehearsal(trial reportEvidenceRehearsal) (*Handlers, error) {
	if h == nil || h.primaryPool == nil || h.pool != h.primaryPool || trial == nil || !trial.OwnsPool(h.primaryPool) {
		return nil, fmt.Errorf("report evidence rehearsal requires the same disposable pool as the writer")
	}
	isolate := *h
	isolate.reportCustody = trial
	return &isolate, nil
}

// WithSurfaceLifecycleRehearsal isolates the optional surface policy to the
// same disposable pool as canonical intake. Serving roles use NewHandlers.
func (h *Handlers) WithSurfaceLifecycleRehearsal(trial surfaceLifecycleRehearsal) (*Handlers, error) {
	if h == nil || h.primaryPool == nil || h.pool != h.primaryPool || trial == nil || !trial.OwnsPool(h.primaryPool) {
		return nil, fmt.Errorf("surface rehearsal requires the same disposable pool as the writer")
	}
	isolated := *h
	isolated.surfaceAuthority = nil
	isolated.surfaceRehearsal = trial
	return &isolated, nil
}

type EventJobPayload = jobs.EventJobPayload

type MeilisearchSyncer interface {
	Enabled() bool
	SyncEvent(ctx context.Context, pool *pgxpool.Pool, eventID string) error
	SyncEventsBatch(ctx context.Context, pool *pgxpool.Pool, eventIDs []string) error
}

type HandlersOptions struct {
	MeiliClient      MeilisearchSyncer
	LifecyclePreview lifecycle.Effective
	SurfaceAuthority SurfaceLifecycleAuthority
	// AuthorAnalyticsWindows overrides the live author-analytics sweeper's
	// window_days list. Values outside the schema CHECK ({7, 30, 90}) are
	// dropped; an entirely-invalid list falls back to the package default.
	AuthorAnalyticsWindows []int
	// IncrementalProfilePublicStats enables O(1) profile_public_stats deltas.
	// When nil, defaults to enabled.
	IncrementalProfilePublicStats *bool
	// IncrementalAuthorActivityDaily enables O(1) author_activity_daily deltas.
	// When nil, defaults to enabled.
	IncrementalAuthorActivityDaily *bool
	// IncrementalWindowedRollups rolls windowed topic/media/hourly stats from
	// fine-grained daily tables. When nil, defaults to enabled.
	IncrementalWindowedRollups *bool
	// IncrementalProfileDiscoveryStats rolls profile_discovery_stats from
	// incremental daily/hourly tables. When nil, defaults to enabled.
	// Requires IncrementalAuthorActivityDaily + IncrementalProfilePublicStats
	// for complete inputs (enforced at worker config validation).
	IncrementalProfileDiscoveryStats *bool
	// EngagementWeighting configures trust-graph weighting of note discovery
	// trending scores (see EngagementWeightingOptions). Zero value disables
	// trust weighting; per-engager dedup and author self-exclusion always
	// apply.
	EngagementWeighting EngagementWeightingOptions
	// SweeperRefreshGap coalesces repeat profile-stats and author-analytics
	// rebuilds of the same pubkey. The worker sets this to a few minutes so a
	// hot author is scored once per gap instead of once per engagement.
	SweeperRefreshGap time.Duration
}

func NewHandlers(pool *pgxpool.Pool) *Handlers {
	return NewHandlersWithOptions(pool, HandlersOptions{})
}

func (h *Handlers) SetHistoricalMaintenancePool(pool *pgxpool.Pool) {
	h.historicalMaintenancePool = pool
}

// EnableDurableReportCustody connects the real projector to the dedicated
// database function after the producer and its runtime grant are staged.
func (h *Handlers) EnableDurableReportCustody(ctx context.Context) error {
	authority, ok := lifecycle.ServingFromContext(ctx)
	if !ok || authority.Generation == 0 {
		return fmt.Errorf("durable report custody requires positive serving authority")
	}
	var ready bool
	if err := h.pool.QueryRow(ctx, `SELECT has_function_privilege(current_user,
		to_regprocedure('lifecycle_expiry.reserve_report_source(bigint,text,text)'), 'EXECUTE')
		IS TRUE AND EXISTS (SELECT FROM lifecycle_evidence_owners WHERE owner='enforcement')`).Scan(&ready); err != nil {
		return fmt.Errorf("check durable report custody: %w", err)
	}
	if !ready {
		return fmt.Errorf("durable report custody requires a configured enforcement owner and scoped serving grant")
	}
	h.durableReportCustody = true
	return nil
}

func boolOptionOrDefault(v *bool, def bool) bool {
	if v == nil {
		return def
	}
	return *v
}

func NewHandlersWithOptions(pool *pgxpool.Pool, options HandlersOptions) *Handlers {
	handlers := &Handlers{
		primaryPool:                      pool,
		meili:                            options.MeiliClient,
		lifecyclePreview:                 options.LifecyclePreview,
		surfaceAuthority:                 options.SurfaceAuthority,
		authorAnalyticsWindows:           normalizeAuthorAnalyticsWindows(options.AuthorAnalyticsWindows),
		incrementalProfilePublicStats:    boolOptionOrDefault(options.IncrementalProfilePublicStats, true),
		incrementalAuthorActivityDaily:   boolOptionOrDefault(options.IncrementalAuthorActivityDaily, true),
		incrementalWindowedRollups:       boolOptionOrDefault(options.IncrementalWindowedRollups, true),
		incrementalProfileDiscoveryStats: boolOptionOrDefault(options.IncrementalProfileDiscoveryStats, true),
		engagementWeighting:              options.EngagementWeighting,
		reconcileCooldown:                newReconcileCooldown(),
		sweeperRefreshGap:                options.SweeperRefreshGap,
	}
	if pool != nil {
		handlers.pool = pool
	}
	return handlers
}

// DeriveEventBundle runs low-cost per-event derivations as a single queued job.
func (h *Handlers) DeriveEventBundle(ctx context.Context, eventID string) error {
	if h == nil || h.pool == nil {
		return fmt.Errorf("handlers are not initialized")
	}
	var compact bool
	if err := h.pool.QueryRow(ctx, `SELECT compact_reply FROM events WHERE id=$1`, eventID).Scan(&compact); err != nil {
		return fmt.Errorf("load event for derivation: %w", err)
	}
	if compact {
		return nil
	}
	steps := []func(context.Context, string) error{
		h.DeriveEventRelationships,
		h.UpdateReplaceableState,
		h.ProjectProfilesLatest,
		h.ProjectAuthorRecentEvent,
		h.ProjectEventHashtags,
		h.ProjectEventURLs,
		h.ProjectEventAttributes,
		h.ProjectProfileFields,
		h.ProjectDMVolume,
		h.ProjectNutzapReceipts,
		h.ProjectExtendedLists,
		h.ProjectSurfaces,
		h.ProjectReplyCounts,
		h.ProjectReactionCounts,
		h.ProjectRepostCounts,
		h.ProjectQuoteCounts,
		h.ProjectReactionEvents,
		h.ProjectRepostEvents,
		h.ProjectDeletionEvents,
		h.ProjectContactListsLatest,
		h.ProjectBookmarkSignals,
		h.ProjectRelayListsLatest,
		h.ProjectDMUnreadCounts,
		h.ProjectZapReceipts,
		h.UpdateThreadProjection,
		h.ProjectCommentEdges,
		h.ProjectReportTargets,
		h.RepairUnresolvedReferences,
		h.ProjectNoteDiscoveryStats,
		// Apply O(1) incremental counter deltas for profile_public_stats and
		// author_activity_daily (plus fine-grained daily helpers). This is
		// the steady-state path; full recomputes remain available as a
		// rebuild/reconciliation backstop when incremental flags are off.
		h.ApplyIncrementalAuthorStats,
		// ProjectProfileDiscoveryStats still needs an out-of-band recompute
		// (and profile_public_stats does too when incremental is disabled).
		// kind=3 is skipped here because ProjectContactListsLatest already
		// marks the same affected set.
		h.MarkProfileStatsDirty,
		// Windowed author-analytics roll-ups still run out-of-band via the
		// author-analytics sweeper. When incremental author_activity_daily
		// is enabled the sweeper skips the expensive daily rebuild and only
		// rolls windows from the already-maintained daily tables.
		h.MarkAuthorAnalyticsDirty,
		// Meilisearch index sync (HTTP round-trip per event, bounded by
		// a 30s timeout) runs out-of-band via the meilisearch sweeper.
		// The bundle just records that the event needs indexing so a
		// transient Meili slowdown can never cap live-pool throughput
		// at live_concurrency * 2/min the way the inline sync did.
		h.MarkMeilisearchDirty,
		h.ProjectPrimalNotification,
	}
	for _, step := range steps {
		if err := step(ctx, eventID); err != nil {
			return err
		}
	}
	return nil
}

// Per-pubkey advisory lock namespaces. Locks are partitioned per
// projection so that the slow author-analytics rebuild (which can hold
// its lock for many seconds while running 9-CTE history aggregations)
// does not block much faster bundle-time updates to unrelated tables
// like profile_public_stats and profile_discovery_stats.
//
// Production observed exactly this failure mode after introducing a
// single shared lock: a sweeper holding the lock for hot pubkey X to
// rebuild author_activity_daily would block bundle workers trying to
// upsert the same pubkey's profile_public_stats row, even though the
// two operations write to disjoint tables and have no real conflict.
//
// Within a namespace the lock is still strictly per-pubkey, so the
// row-contention failure mode the lock was originally introduced to
// prevent (concurrent DELETE+INSERT chains on author_activity_daily)
// remains addressed.
const (
	pubkeyLockNamespaceAuthorAnalytics       = "author_analytics"
	pubkeyLockNamespaceProfilePublicStats    = "profile_public_stats"
	pubkeyLockNamespaceProfileDiscoveryStats = "profile_discovery_stats"
	pubkeyLockNamespaceBookmarkLists         = "bookmark_lists"
	pubkeyLockNamespaceBookmarkStats         = "bookmark_stats"
)

// lockPubkeyForWriteTx acquires a transaction-scoped PostgreSQL advisory
// lock keyed on (pubkey, namespace). It must be called at the very start
// of any transaction that performs heavy multi-row writes against
// per-author projection tables.
//
// Without this lock, two workers processing different events from the
// same hot pubkey can enter the same DELETE/INSERT path concurrently and
// end up fighting for row-level locks for many minutes — observed in
// production as transactionid waits stretching past 10 minutes that
// effectively serialize the entire derivation pipeline on a handful of
// high-volume authors.
//
// The lock is transaction-scoped (pg_advisory_xact_lock), so it
// auto-releases on commit or rollback. The 64-bit lock key is computed
// as hashtextextended(pubkey) XOR hashtextextended(namespace, seed=1) so
// different namespaces yield independent key spaces without any string
// concatenation — concatenation broke in production because Postgres
// rejects NUL bytes (0x00) inside TEXT parameters with SQLSTATE 22021,
// failing every bundle that touched a per-pubkey lock. A hash collision
// merely causes brief unnecessary serialization of two unrelated keys,
// never a correctness issue.
func lockPubkeyForWriteTx(ctx context.Context, tx pgx.Tx, pubkey, namespace string) error {
	if pubkey == "" {
		return nil
	}
	if namespace == "" {
		return fmt.Errorf("lockPubkeyForWriteTx: namespace is required")
	}
	if _, err := tx.Exec(ctx, `
		SELECT pg_advisory_xact_lock(
			hashtextextended($1, 0) # hashtextextended($2, 1)
		)
	`, pubkey, namespace); err != nil {
		return fmt.Errorf("acquire per-pubkey write lock for %s ns=%s: %w", pubkey, namespace, err)
	}
	return nil
}

// tryLockPubkeyForWriteTx attempts the same transaction-scoped lock as
// lockPubkeyForWriteTx and returns immediately when another transaction
// already holds it. A second call in the same transaction succeeds, so a
// caller can reserve the lock and then call lockPubkeyForWriteTx.
func tryLockPubkeyForWriteTx(ctx context.Context, tx pgx.Tx, pubkey, namespace string) (bool, error) {
	if pubkey == "" {
		return true, nil
	}
	if namespace == "" {
		return false, fmt.Errorf("tryLockPubkeyForWriteTx: namespace is required")
	}
	var locked bool
	if err := tx.QueryRow(ctx, `
		SELECT pg_try_advisory_xact_lock(
			hashtextextended($1, 0) # hashtextextended($2, 1)
		)
	`, pubkey, namespace).Scan(&locked); err != nil {
		return false, fmt.Errorf("try per-pubkey write lock for %s ns=%s: %w", pubkey, namespace, err)
	}
	return locked, nil
}
