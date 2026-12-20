package derivation

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/relayintel"
)

// MarkMeilisearchDirty replaces the in-bundle SyncMeilisearch call with a
// cheap upsert into pending_meilisearch_syncs for events that need search
// indexing.
//
// The actual HTTP sync (which can take up to ~30s when Meilisearch is
// slow, single-handedly capping live-pool throughput at
// live_concurrency * 2/min) runs out-of-band in
// DrainPendingMeilisearchSyncBatch, scheduled by the worker's
// meilisearch sweeper loop. Marking covers kind-0 profiles and every
// kind in the notes index. Duplicates collapse via the PRIMARY KEY,
// and the sweeper drains them in batches so search index lag stays
// small even during heavy ingest.
//
// Skips events whose source row no longer exists (e.g., deleted between
// enqueue and dispatch) and events that are not indexed; the bundle
// should not dead-letter on this.
func (h *Handlers) MarkMeilisearchDirty(ctx context.Context, eventID string) error {
	if h == nil || h.pool == nil {
		return fmt.Errorf("handlers are not initialized")
	}
	if h.meili == nil || !h.meili.Enabled() {
		return nil
	}
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return fmt.Errorf("event id is required")
	}

	var kind int
	var pubkey string
	if err := h.pool.QueryRow(ctx, `
		SELECT kind, pubkey
		FROM events
		WHERE id = $1
	`, eventID).Scan(&kind, &pubkey); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return fmt.Errorf("load event for meilisearch dirty marking: %w", err)
	}
	if kind != 0 && !nostr.IsIndexedNoteKind(kind) {
		return nil
	}
	synthetic, err := relayintel.LookupSynthetic(ctx, h.pool, pubkey)
	if err != nil {
		return fmt.Errorf("synthetic identity: %w", err)
	}
	if synthetic {
		return nil
	}
	// Bump marked_at on conflict so a re-mark during an in-flight FullSync
	// survives the post-sync prune (which only deletes marked_at <= sync start).
	if _, err := lifecycle.ExecServing(ctx, h.pool, `
		INSERT INTO pending_meilisearch_syncs (event_id, kind)
		VALUES ($1, $2)
		ON CONFLICT (event_id) DO UPDATE
		SET marked_at = now()
	`, eventID, kind); err != nil {
		return fmt.Errorf("mark meilisearch dirty: %w", err)
	}
	return nil
}

// meiliClaimTarget selects which pending rows a drain claims. A mixed
// batch makes Meilisearch commit every index: the notes commit costs the
// same ~30s for a few dozen documents as it would for a full batch, and
// running it beside every profile batch left the profiles index idle for
// that whole commit. Profiles are almost the entire backlog, so they drain
// on their own. Notes drain only once a full batch is waiting, or the
// oldest note has waited out the sweeper interval.
type meiliClaimTarget int

const (
	meiliClaimOldest meiliClaimTarget = iota
	meiliClaimProfiles
	meiliClaimNotes
)

// DrainPendingMeilisearchSyncBatch claims one kind — whichever pending row
// is oldest — and syncs it. Profile rows for the same author collapse to a
// single upsert.
func (h *Handlers) DrainPendingMeilisearchSyncBatch(ctx context.Context, limit int) (int, error) {
	synced, _, err := h.drainPendingMeilisearchSyncBatch(ctx, limit, meiliClaimOldest)
	return synced, err
}

// DrainPendingProfileMeilisearchSyncBatch drains kind-0 rows only. Picked
// counts rows locked before same-author duplicates were collapsed, so a
// full claim still reports picked == limit when many authors repeat.
func (h *Handlers) DrainPendingProfileMeilisearchSyncBatch(ctx context.Context, limit int) (synced, picked int, err error) {
	return h.drainPendingMeilisearchSyncBatch(ctx, limit, meiliClaimProfiles)
}

// DrainPendingNoteMeilisearchSyncBatch drains indexed note kinds only.
func (h *Handlers) DrainPendingNoteMeilisearchSyncBatch(ctx context.Context, limit int) (synced, picked int, err error) {
	return h.drainPendingMeilisearchSyncBatch(ctx, limit, meiliClaimNotes)
}

// IndexedNoteSyncDue reports whether a note commit is worth its fixed cost.
// A full batch always is. A short batch is, once the oldest note has waited
// maxWait, so a trickle still lands.
func (h *Handlers) IndexedNoteSyncDue(ctx context.Context, batchSize int, maxWait time.Duration) (bool, error) {
	if h == nil || h.pool == nil {
		return false, fmt.Errorf("handlers are not initialized")
	}
	var pending int64
	var oldestSeconds float64
	if err := h.pool.QueryRow(ctx, `
		SELECT COUNT(*),
		       COALESCE(EXTRACT(EPOCH FROM (now() - MIN(marked_at))), 0)
		FROM pending_meilisearch_syncs
		WHERE kind IN (`+nostr.IndexedNoteKindsSQL+`)
          AND (claim_until IS NULL OR claim_until <= now())
	`).Scan(&pending, &oldestSeconds); err != nil {
		return false, fmt.Errorf("read pending note sync stats: %w", err)
	}
	if oldestSeconds < 0 {
		oldestSeconds = 0
	}
	return NoteSyncDue(int(pending), time.Duration(oldestSeconds*float64(time.Second)), batchSize, maxWait), nil
}

// NoteSyncDue is the decision IndexedNoteSyncDue applies to a note-queue
// snapshot. A full batch is always due. A shorter one waits out maxWait so
// the notes commit is not spent on a handful of fresh documents.
func NoteSyncDue(pending int, oldest time.Duration, batchSize int, maxWait time.Duration) bool {
	if pending <= 0 || batchSize <= 0 {
		return false
	}
	if pending >= batchSize {
		return true
	}
	return maxWait > 0 && oldest >= maxWait
}

// Read the durable identity registry in the same snapshot as the events. This
// avoids one identity-epoch round trip per author and also sees registrations
// from other workers. In-process registrations can precede their database write.
func (h *Handlers) indexableMeilisearchEvents(ctx context.Context, eventIDs []string) ([]string, error) {
	rows, err := h.pool.Query(ctx, `
  SELECT e.id, e.pubkey, i.pubkey IS NOT NULL
    FROM events e
    LEFT JOIN relay_probe_identities i ON i.pubkey = lower(btrim(e.pubkey))
        AND (i.expires_at IS NULL OR i.expires_at > statement_timestamp())
    WHERE e.id = ANY($1::text[]) AND (e.kind = 0 OR e.kind IN (`+nostr.IndexedNoteKindsSQL+`))`, eventIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := make([]string, 0, len(eventIDs))
	for rows.Next() {
		var id, pubkey string
		var registered bool
		if err := rows.Scan(&id, &pubkey, &registered); err != nil {
			return nil, err
		}
		if registered {
			relayintel.RememberSynthetic(pubkey)
			continue
		}
		if !relayintel.SyntheticPubkey(pubkey) {
			ids = append(ids, id)
		}
	}
	return ids, rows.Err()
}

func (h *Handlers) drainPendingMeilisearchSyncBatch(ctx context.Context, limit int, target meiliClaimTarget) (synced, picked int, err error) {
	if h == nil || h.pool == nil {
		return 0, 0, fmt.Errorf("handlers are not initialized")
	}
	if limit <= 0 || h.meili == nil || !h.meili.Enabled() {
		return 0, 0, nil
	}
	// Production supplies the sweeper's configured deadline. Give a standalone
	// drain the same default bound so its claim can always expire after a crash.
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()
	}
	claim, err := h.claimPendingMeilisearchSyncs(ctx, limit, target)
	if err != nil || claim.picked == 0 {
		return 0, 0, err
	}
	// A token represents one note or one author's metadata updates. Acknowledge
	// only verified exclusions and confirmed Meilisearch writes.
	var completed []string
	var rotateFailed bool
	defer func() {
		if finishErr := h.finishMeilisearchClaim(ctx, claim, completed, rotateFailed); finishErr != nil {
			synced = 0
			err = errors.Join(err, fmt.Errorf("finish meilisearch claim: %w", finishErr))
		}
	}()
	ids, err := h.indexableMeilisearchEvents(ctx, claim.ids)
	if err != nil {
		return 0, claim.picked, fmt.Errorf("check synthetic identities: %w", err)
	}
	if len(ids) == 0 {
		completed = claim.tokens
		return 0, claim.picked, nil
	}
	batchErr := h.meili.SyncEventsBatch(ctx, h.primaryPool, ids)
	if batchErr == nil {
		completed = claim.tokens
		return len(ids), claim.picked, nil
	}
	if errors.Is(batchErr, context.DeadlineExceeded) || errors.Is(batchErr, context.Canceled) || ctx.Err() != nil {
		return 0, 0, fmt.Errorf("meilisearch batch sync interrupted: %w", batchErr)
	}
	// Isolate a bad document. Any remaining work, including a canceled
	// fallback, is retried in a later batch.
	rotateFailed = true
	retry := make(map[string]bool, len(ids))
	for _, id := range ids {
		retry[id] = true
	}
	var fallbackErr error
	for _, id := range ids {
		if ctx.Err() != nil {
			fallbackErr = errors.Join(fallbackErr, ctx.Err())
			break
		}
		if e := h.meili.SyncEvent(ctx, h.primaryPool, id); e != nil {
			if fallbackErr == nil {
				fallbackErr = fmt.Errorf("meilisearch sync for %s: %w", id, e)
			}
			continue
		}
		delete(retry, id)
		synced++
	}
	for i, id := range claim.ids {
		if !retry[id] {
			completed = append(completed, claim.tokens[i])
		}
	}
	if fallbackErr == nil {
		fallbackErr = fmt.Errorf("meilisearch batch sync fell back to per-event: %w", batchErr)
	}
	return synced, claim.picked, fallbackErr
}

// PendingMeilisearchSyncBacklog returns the current depth of the dirty
// queue. Exposed for metrics / admin observability.
func (h *Handlers) PendingMeilisearchSyncBacklog(ctx context.Context) (int64, error) {
	if h == nil || h.pool == nil {
		return 0, fmt.Errorf("handlers are not initialized")
	}
	var n int64
	if err := h.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM pending_meilisearch_syncs
	`).Scan(&n); err != nil {
		return 0, fmt.Errorf("count pending meilisearch syncs: %w", err)
	}
	return n, nil
}

// PendingMeilisearchSyncStats returns both the queue depth and the age of the
// oldest pending entry. The oldest-age signal is the search-index-lag SLO:
// unlike a raw backlog count it stays flat under steady high throughput and
// only grows when the sweeper cannot keep up. Returns a zero age when the
// queue is empty.
func (h *Handlers) PendingMeilisearchSyncStats(ctx context.Context) (backlog int64, oldestAge time.Duration, err error) {
	if h == nil || h.pool == nil {
		return 0, 0, fmt.Errorf("handlers are not initialized")
	}
	var oldestAgeSeconds float64
	if err := h.pool.QueryRow(ctx, `
		SELECT
			COUNT(*),
			COALESCE(EXTRACT(EPOCH FROM (now() - MIN(marked_at))), 0)
		FROM pending_meilisearch_syncs
	`).Scan(&backlog, &oldestAgeSeconds); err != nil {
		return 0, 0, fmt.Errorf("read pending meilisearch sync stats: %w", err)
	}
	if oldestAgeSeconds < 0 {
		oldestAgeSeconds = 0
	}
	return backlog, time.Duration(oldestAgeSeconds * float64(time.Second)), nil
}
