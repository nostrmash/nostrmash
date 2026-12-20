package relayintel

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

// BackfillKinds are the stored kinds the resumable projection walks.
func BackfillKinds() []int {
	return []int{
		KindLegacyContact, KindPublicRelayList, KindBlockedRelays, KindSearchRelays,
		KindFavoriteRelays, KindPrivateRelays, KindDMRelays, KindKeyPackageList,
		KindBlossomServers, KindWikiRelays, KindRelaySet,
	}
}

// membershipUnknown is the column default from migration 000145. It means
// this head has not been checked against its authoritative event.
// membershipUnreadable means that event could not establish a set. It is not
// a valid empty configuration, and reconcile does not retry it every tick.
const (
	membershipUnknown            = -1
	membershipUnreadable         = -2
	membershipIntegrityCursorTag = "membership_v1"
	// Limit canonical rows examined per tick, including heads that need no work.
	reconcileScanMultiplier = 64
	reconcileMinScanRows    = 1024

	// Ordinary replaceable kinds project only the empty coordinate, even if a legacy row carried a d tag.
	reconcileCoordinatePredicate = `(rs.d_tag = '' OR (rs.kind >= 30000 AND rs.kind < 40000))`
	reconcileEligiblePredicate   = `(h.event_id IS NULL OR h.event_id <> rs.event_id OR h.needs_replay OR h.membership_count = -1)`
	reconcileLiveEventPredicate  = `NOT EXISTS (
		      SELECT 1 FROM deletion_events de
		      WHERE de.target_event_id = rs.event_id AND de.deleter_pubkey = rs.pubkey
		  )
		  AND NOT EXISTS (
		      SELECT 1 FROM deletion_addresses da
		      WHERE da.pubkey = rs.pubkey
		        AND da.kind = rs.kind
		        AND da.created_at >= rs.created_at
		        AND (
		            (rs.kind >= 30000 AND rs.kind < 40000 AND da.d_tag = rs.d_tag)
		            OR rs.kind < 30000
		            OR rs.kind >= 40000
		        )
		  )
		  AND EXISTS (SELECT 1 FROM events ev WHERE ev.id = rs.event_id)`
)

// BackfillBatch reconciles one page of relay heads that are missing, stale,
// marked for replay, or still missing membership integrity metadata, then
// projects one page of stored events for the next unfinished kind.
// It does not dial relays and it does not scan unrelated replaceable kinds.
// Historical tie repair is RunCanonicalRepair.
func BackfillBatch(ctx context.Context, pool *pgxpool.Pool, batch int) error {
	if pool == nil {
		return ErrNotReady
	}
	if batch <= 0 || batch > 1000 {
		batch = 200
	}
	if err := reconcileAuthoritative(ctx, pool, batch); err != nil {
		return err
	}
	for _, kind := range BackfillKinds() {
		done, err := backfillKind(ctx, pool, kind, batch)
		if err != nil {
			return err
		}
		if !done {
			return nil
		}
	}
	return nil
}

// RepairCanonicalBatch applies one page of NIP-01 tie repair and one page of
// address-deletion backfill. Both functions return immediately once their
// cursors are idle. Projection flags do not gate this work.
func RepairCanonicalBatch(ctx context.Context, pool *pgxpool.Pool, batch int) error {
	if pool == nil {
		return ErrNotReady
	}
	if batch <= 0 || batch > 200 {
		batch = 200
	}
	// Each cursor advances in its own bounded transaction. Bind the generation
	// on that same connection before the SQL function can write any tombstone
	// or winner. A policy change between pages fences the second page.
	page := func(query string, args ...any) error {
		tx, err := lifecycle.BeginServingTx(ctx, pool)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		var rows int
		if err := tx.QueryRow(ctx, query, args...).Scan(&rows); err != nil {
			if SchemaMissing(err) || undefinedFunction(err) {
				return nil
			}
			return wrapDB(err)
		}
		return tx.Commit(ctx)
	}
	if err := page(`SELECT repair_replaceable_tie($1, $2)`, batch, ProjectionEnabled()); err != nil {
		return err
	}
	return page(`SELECT backfill_deletion_addresses($1)`, batch)
}

// RunCanonicalRepair keeps canonical replaceable winners and deletion
// tombstones moving even when relay projection, statistics, and probes are off.
func RunCanonicalRepair(ctx context.Context, log Logger, pool *pgxpool.Pool, batch int) {
	if pool == nil || log == nil {
		return
	}
	log.Info("relay_intel_canonical_repair_enabled", "batch", batch)
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		if err := RepairCanonicalBatch(ctx, pool, batch); err != nil {
			metrics.IncWorkerBackgroundLoopError("relay_intel_canonical_repair")
			log.Error("relay_intel_canonical_repair", "error", err.Error())
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func releaseSessionLock(conn *pgxpool.Conn, held bool, query string, args ...any) {
	if conn == nil {
		return
	}
	if held {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var released bool
		err := conn.QueryRow(unlockCtx, query, args...).Scan(&released)
		if err != nil || !released {
			_ = conn.Conn().Close(context.Background())
		}
	}
	conn.Release()
}

// ResetProjectionReconcile makes the next backfill tick walk relay heads again.
// Process start uses this so projection that was off can catch up without
// waiting out the idle interval.
func ResetProjectionReconcile(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return ErrNotReady
	}
	_, err := pool.Exec(ctx, `
		INSERT INTO relay_intel_work_cursor (work_name, idle, next_run_at)
		VALUES ('projection_reconcile', false, now())
		ON CONFLICT (work_name) DO UPDATE
		SET idle = false,
		    next_run_at = now(),
		    updated_at = now()
	`)
	return wrapDB(err)
}

func backfillKind(ctx context.Context, pool *pgxpool.Pool, kind, batch int) (bool, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return false, err
	}
	locked := false
	defer func() {
		releaseSessionLock(conn, locked, `SELECT pg_advisory_unlock(hashtext('nostrmash-relay-intel-backfill'), $1::int)`, int32(kind))
	}()
	var held bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext('nostrmash-relay-intel-backfill'), $1::int)`, int32(kind)).Scan(&held); err != nil {
		return false, wrapDB(err)
	}
	locked = held
	if !locked {
		return true, nil
	}
	if _, err := conn.Exec(ctx, `
		INSERT INTO relay_intel_backfill_cursor (source_kind)
		VALUES ($1)
		ON CONFLICT (source_kind) DO NOTHING
	`, kind); err != nil {
		return false, wrapDB(err)
	}
	var created int64
	var eventID string
	var done bool
	err = conn.QueryRow(ctx, `
		SELECT last_created_at, last_event_id, done
		FROM relay_intel_backfill_cursor
		WHERE source_kind = $1
	`, kind).Scan(&created, &eventID, &done)
	if err != nil {
		return false, wrapDB(err)
	}
	if done {
		metrics.SetRelayIntelBackfillDone(kind, 1)
		return true, nil
	}
	metrics.SetRelayIntelBackfillDone(kind, 0)
	rows, err := conn.Query(ctx, `
		SELECT e.id, e.pubkey, e.created_at, e.content, e.raw_json::text
		FROM replaceable_state rs
		JOIN events e ON e.id = rs.event_id
		WHERE rs.kind = $1
		  AND (e.created_at, e.id) > ($2, $3)
		ORDER BY e.created_at ASC, e.id ASC
		LIMIT $4
	`, kind, created, eventID, batch)
	if err != nil {
		return false, wrapDB(err)
	}
	defer rows.Close()
	type row struct {
		id, pubkey, content, raw string
		created                  int64
	}
	page := make([]row, 0, batch)
	for rows.Next() {
		var item row
		if err := rows.Scan(&item.id, &item.pubkey, &item.created, &item.content, &item.raw); err != nil {
			return false, err
		}
		page = append(page, item)
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	added := int64(0)
	for _, item := range page {
		var payload struct {
			Tags [][]string `json:"tags"`
		}
		if err := json.Unmarshal([]byte(item.raw), &payload); err != nil {
			metrics.IncRelayIntelBackfill("malformed")
		} else {
			tx, err := conn.Begin(ctx)
			if err != nil {
				return false, err
			}
			err = Project(ctx, tx, EventInput{
				Pubkey: item.pubkey, EventID: item.id, Kind: kind,
				CreatedAt: item.created, Content: item.content, Tags: payload.Tags,
			})
			if err != nil {
				_ = tx.Rollback(ctx)
				if SchemaMissing(err) {
					return false, ErrNotReady
				}
				if skippable(err) {
					metrics.IncRelayIntelBackfill("error")
				} else {
					return false, err
				}
			} else if err := tx.Commit(ctx); err != nil {
				return false, err
			} else {
				metrics.IncRelayIntelBackfill("applied")
			}
		}
		created = item.created
		eventID = item.id
		added++
	}
	finished := len(page) < batch
	if _, err := conn.Exec(ctx, `
		UPDATE relay_intel_backfill_cursor
		SET last_created_at = $2,
		    last_event_id = $3,
		    done = $4,
		    processed = processed + $5,
		    updated_at = now()
		WHERE source_kind = $1
		  AND ($2, $3) >= (last_created_at, last_event_id)
	`, kind, created, eventID, finished, added); err != nil {
		return false, wrapDB(err)
	}
	if finished {
		metrics.SetRelayIntelBackfillDone(kind, 1)
	}
	return finished, nil
}

func reconcileAuthoritative(ctx context.Context, pool *pgxpool.Pool, batch int) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	locked := false
	defer func() {
		releaseSessionLock(conn, locked, `SELECT pg_advisory_unlock(hashtext('nostrmash-relay-intel-reconcile'))`)
	}()
	var held bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext('nostrmash-relay-intel-reconcile'))`).Scan(&held); err != nil {
		return wrapDB(err)
	}
	locked = held
	if !locked {
		return nil
	}
	if _, err := conn.Exec(ctx, `
		INSERT INTO relay_intel_work_cursor (work_name)
		VALUES ('projection_reconcile')
		ON CONFLICT (work_name) DO NOTHING
	`); err != nil {
		if SchemaMissing(err) {
			return nil
		}
		return wrapDB(err)
	}
	var cursorKind int
	var cursorPubkey, cursorDTag, cursorTag string
	var idle bool
	var nextRun time.Time
	if err := conn.QueryRow(ctx, `
		SELECT cursor_kind, cursor_pubkey, cursor_d_tag, cursor_tag, idle, next_run_at
		FROM relay_intel_work_cursor
		WHERE work_name = 'projection_reconcile'
	`).Scan(&cursorKind, &cursorPubkey, &cursorDTag, &cursorTag, &idle, &nextRun); err != nil {
		return wrapDB(err)
	}
	kinds := backfillKindArgs()
	// membership_v1 means the historical walk finished. Later passes read only
	// heads flagged needs_replay or membership_count = -1. A finished cursor
	// must not walk replaceable_state again.
	if cursorTag == membershipIntegrityCursorTag {
		if idle && nextRun.After(time.Now()) {
			metrics.SetRelayIntelMembershipIntegrityPending(0)
			return nil
		}
		return reconcileFlaggedHeads(ctx, conn, kinds, batch)
	}
	if idle && nextRun.After(time.Now()) {
		// A finished historical backfill cursor must not hide heads whose
		// membership metadata is still the pre-000145 default.
		cursorKind = 0
		cursorPubkey = ""
		cursorDTag = ""
	}
	scanLimit := max(reconcileMinScanRows, batch*reconcileScanMultiplier)
	rows, err := conn.Query(ctx, `
		WITH candidates AS MATERIALIZED (
			SELECT rs.pubkey, rs.kind, rs.d_tag, rs.event_id, rs.created_at
			FROM replaceable_state rs
			WHERE rs.kind = ANY($1::int[])
			  AND (rs.kind, rs.pubkey, rs.d_tag) > ($2, $3, $4)
			  AND `+reconcileCoordinatePredicate+`
			ORDER BY rs.kind, rs.pubkey, rs.d_tag
			LIMIT $6
		), eligible AS (
			SELECT rs.pubkey, rs.kind, rs.d_tag, rs.event_id, rs.created_at
			FROM candidates rs
			LEFT JOIN relay_config_heads h
			  ON h.pubkey = rs.pubkey AND h.source_kind = rs.kind AND h.d_tag = rs.d_tag
			WHERE `+reconcileEligiblePredicate+`
			  AND `+reconcileLiveEventPredicate+`
			ORDER BY rs.kind, rs.pubkey, rs.d_tag
			LIMIT $5
		), tail AS (
			SELECT pubkey, kind, d_tag, count(*) OVER () AS scanned
			FROM candidates
			ORDER BY kind DESC, pubkey DESC, d_tag DESC
			LIMIT 1
		)
		SELECT pubkey, kind, d_tag, event_id, created_at, true AS actionable, 0::bigint AS scanned
		FROM eligible
		UNION ALL
		SELECT pubkey, kind, d_tag, '', 0, false, scanned
		FROM tail
		ORDER BY actionable DESC, kind, pubkey, d_tag
	`, kinds, cursorKind, cursorPubkey, cursorDTag, batch, scanLimit)
	if err != nil {
		if SchemaMissing(err) {
			return nil
		}
		return wrapDB(err)
	}
	defer rows.Close()
	page := make([]reconcileItem, 0, batch)
	var tail reconcileItem
	var scanned int64
	for rows.Next() {
		var row reconcileItem
		var actionable bool
		var windowSize int64
		if err := rows.Scan(&row.pubkey, &row.kind, &row.dTag, &row.id, &row.created, &actionable, &windowSize); err != nil {
			return err
		}
		if actionable {
			page = append(page, row)
		} else {
			tail, scanned = row, windowSize
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := projectReconcilePage(ctx, conn, page); err != nil {
		return err
	}
	// A full actionable page may leave eligible rows before the scan tail.
	// An otherwise full scan window can advance past every rejected candidate.
	if len(page) < batch && scanned < int64(scanLimit) {
		pending, pendingErr := countEligibleHeads(ctx, conn, kinds)
		if pendingErr != nil {
			return pendingErr
		}
		metrics.SetRelayIntelMembershipIntegrityPending(float64(pending))
		tag := ""
		if pending == 0 {
			tag = membershipIntegrityCursorTag
		}
		_, err = conn.Exec(ctx, `
			UPDATE relay_intel_work_cursor
			SET cursor_kind = 0,
			    cursor_pubkey = '',
			    cursor_d_tag = '',
			    cursor_tag = $2,
			    idle = true,
			    next_run_at = now() + interval '15 minutes',
			    last_completed_at = now(),
			    last_rows = $1,
			    updated_at = now()
			WHERE work_name = 'projection_reconcile'
		`, len(page), tag)
	} else {
		last := tail
		if len(page) == batch {
			last = page[len(page)-1]
		}
		_, err = conn.Exec(ctx, `
			UPDATE relay_intel_work_cursor
			SET cursor_kind = $1,
			    cursor_pubkey = $2,
			    cursor_d_tag = $3,
			    idle = false,
			    last_rows = $4,
			    updated_at = now()
			WHERE work_name = 'projection_reconcile'
		`, last.kind, last.pubkey, last.dTag, len(page))
	}
	if err != nil {
		return wrapDB(err)
	}
	return nil
}

// reconcileFlaggedHeads projects heads the partial index can name.
// It does not walk replaceable_state. Missing heads are created by live
// projection; this pass repairs needs_replay and unknown membership counts.
func reconcileFlaggedHeads(ctx context.Context, conn *pgxpool.Conn, kinds []int32, batch int) error {
	rows, err := conn.Query(ctx, `
		SELECT rs.pubkey, rs.kind, rs.d_tag, rs.event_id, rs.created_at
		FROM relay_config_heads h
		JOIN replaceable_state rs
		  ON rs.pubkey = h.pubkey AND rs.kind = h.source_kind AND rs.d_tag = h.d_tag
		WHERE (h.needs_replay OR h.membership_count = -1)
		  AND h.source_kind = ANY($1::int[])
		  AND `+reconcileCoordinatePredicate+`
		  AND `+reconcileLiveEventPredicate+`
		ORDER BY h.updated_at, h.pubkey, h.source_kind, h.d_tag
		LIMIT $2
	`, kinds, batch)
	if err != nil {
		if SchemaMissing(err) {
			return nil
		}
		return wrapDB(err)
	}
	defer rows.Close()
	page := make([]reconcileItem, 0, batch)
	for rows.Next() {
		var row reconcileItem
		if err := rows.Scan(&row.pubkey, &row.kind, &row.dTag, &row.id, &row.created); err != nil {
			return err
		}
		page = append(page, row)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := projectReconcilePage(ctx, conn, page); err != nil {
		return err
	}
	var pending int
	if len(page) == batch {
		if err := conn.QueryRow(ctx, `
			SELECT count(*)
			FROM relay_config_heads h
			WHERE (h.needs_replay OR h.membership_count = -1)
			  AND h.source_kind = ANY($1::int[])
		`, kinds).Scan(&pending); err != nil {
			return wrapDB(err)
		}
	}
	metrics.SetRelayIntelMembershipIntegrityPending(float64(pending))
	next := "now() + interval '15 minutes'"
	if pending > 0 {
		next = "now()"
	}
	_, err = conn.Exec(ctx, `
		UPDATE relay_intel_work_cursor
		SET idle = true,
		    next_run_at = `+next+`,
		    cursor_tag = $2,
		    last_completed_at = CASE WHEN $3 THEN now() ELSE last_completed_at END,
		    last_rows = $1,
		    updated_at = now()
		WHERE work_name = 'projection_reconcile'
	`, len(page), membershipIntegrityCursorTag, pending == 0)
	if err != nil {
		return wrapDB(err)
	}
	return nil
}

type reconcileItem struct {
	pubkey, dTag, id, content, raw string
	kind                           int
	created                        int64
}

func projectReconcilePage(ctx context.Context, conn *pgxpool.Conn, page []reconcileItem) error {
	for i := range page {
		if err := conn.QueryRow(ctx, `
			SELECT content, raw_json::text FROM events WHERE id = $1
		`, page[i].id).Scan(&page[i].content, &page[i].raw); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			return err
		}
	}
	for _, row := range page {
		runReconcileRowHook(row.pubkey, row.kind, row.id)
		if !HandlesKind(row.kind) || row.raw == "" {
			if err := stampUnreadableHead(ctx, conn, row.pubkey, row.dTag, row.id, row.kind, row.created); err != nil {
				return err
			}
			continue
		}
		var payload struct {
			Tags [][]string `json:"tags"`
		}
		if json.Unmarshal([]byte(row.raw), &payload) != nil {
			if err := stampUnreadableHead(ctx, conn, row.pubkey, row.dTag, row.id, row.kind, row.created); err != nil {
				return err
			}
			continue
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		err = Project(ctx, tx, EventInput{
			Pubkey: row.pubkey, EventID: row.id, Kind: row.kind, CreatedAt: row.created, Content: row.content, Tags: payload.Tags,
		})
		if err != nil {
			_ = tx.Rollback(ctx)
			if SchemaMissing(err) || skippable(err) {
				if err := stampUnreadableHead(ctx, conn, row.pubkey, row.dTag, row.id, row.kind, row.created); err != nil {
					return err
				}
				continue
			}
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}

func backfillKindArgs() []int32 {
	kinds := make([]int32, len(BackfillKinds()))
	for i, kind := range BackfillKinds() {
		kinds[i] = int32(kind)
	}
	return kinds
}

// ProjectionReconcileStatus reports whether historical membership metadata
// still needs a pass. UpgradeComplete is true when no live relay head is
// missing, stale, marked for replay, or still at the unknown count.
type ProjectionReconcileStatus struct {
	PendingEligible   int
	Idle              bool
	IntegrityRecorded bool
	UpgradeComplete   bool
}

func ReadProjectionReconcileStatus(ctx context.Context, pool *pgxpool.Pool) (ProjectionReconcileStatus, error) {
	var status ProjectionReconcileStatus
	if pool == nil {
		return status, ErrNotReady
	}
	var tag string
	err := pool.QueryRow(ctx, `
		SELECT idle, cursor_tag
		FROM relay_intel_work_cursor
		WHERE work_name = 'projection_reconcile'
	`).Scan(&status.Idle, &tag)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) || SchemaMissing(err) {
			return status, nil
		}
		return status, wrapDB(err)
	}
	status.IntegrityRecorded = tag == membershipIntegrityCursorTag
	pending, err := countEligibleHeads(ctx, pool, backfillKindArgs())
	if err != nil {
		return status, err
	}
	status.PendingEligible = pending
	status.UpgradeComplete = pending == 0
	return status, nil
}

type headCounter interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func countEligibleHeads(ctx context.Context, q headCounter, kinds []int32) (int, error) {
	var pending int
	err := q.QueryRow(ctx, `
		SELECT count(*)
		FROM replaceable_state rs
		LEFT JOIN relay_config_heads h
		  ON h.pubkey = rs.pubkey AND h.source_kind = rs.kind AND h.d_tag = rs.d_tag
		WHERE rs.kind = ANY($1::int[])
		  AND `+reconcileCoordinatePredicate+`
		  AND `+reconcileEligiblePredicate+`
		  AND `+reconcileLiveEventPredicate+`
	`, kinds).Scan(&pending)
	if err != nil {
		if SchemaMissing(err) {
			return 0, nil
		}
		return 0, wrapDB(err)
	}
	return pending, nil
}

func stampUnreadableHead(ctx context.Context, conn *pgxpool.Conn, pubkey, dTag, eventID string, kind int, created int64) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	tag, err := tx.Exec(ctx, `
		INSERT INTO relay_config_heads (
			pubkey, source_kind, d_tag, event_id, created_at, declaration_source,
			needs_replay, membership_count, membership_digest
		)
		SELECT $1, $2, $3, $4, $5, 'modern', false, $6, ''
		WHERE relay_intel_may_project($1, $2, $3, $4, $5, NULL::text, NULL::bigint)
		ON CONFLICT (pubkey, source_kind, d_tag) DO UPDATE
		SET event_id = EXCLUDED.event_id,
		    created_at = EXCLUDED.created_at,
		    needs_replay = false,
		    membership_count = EXCLUDED.membership_count,
		    membership_digest = '',
		    updated_at = now()
		WHERE relay_intel_may_project(
		    EXCLUDED.pubkey, EXCLUDED.source_kind, EXCLUDED.d_tag,
		    EXCLUDED.event_id, EXCLUDED.created_at, NULL::text, NULL::bigint
		)
		  AND (
		      relay_config_heads.membership_count = $7
		      OR relay_config_heads.event_id IS DISTINCT FROM EXCLUDED.event_id
		  )
	`, pubkey, kind, dTag, eventID, created, membershipUnreadable, membershipUnknown)
	if err != nil {
		if SchemaMissing(err) || skippable(err) {
			return nil
		}
		return wrapDB(err)
	}
	if tag.RowsAffected() == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM relay_role_memberships
		WHERE pubkey = $1 AND source_kind = $2 AND d_tag = $3
	`, pubkey, kind, dTag); err != nil {
		return wrapDB(err)
	}
	return tx.Commit(ctx)
}

var (
	reconcileRowHookMu sync.Mutex
	reconcileRowHook   func(pubkey string, kind int, eventID string)
)

// SetReconcileRowHook installs a test hook that runs after a reconcile
// candidate is read and before it is written. Production leaves it unset.
func SetReconcileRowHook(fn func(pubkey string, kind int, eventID string)) {
	reconcileRowHookMu.Lock()
	reconcileRowHook = fn
	reconcileRowHookMu.Unlock()
}

func runReconcileRowHook(pubkey string, kind int, eventID string) {
	reconcileRowHookMu.Lock()
	fn := reconcileRowHook
	reconcileRowHookMu.Unlock()
	if fn != nil {
		fn(pubkey, kind, eventID)
	}
}

func undefinedFunction(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "42883"
}

func skippable(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23503", "22P02", "22001":
			return true
		}
	}
	return errors.Is(err, pgx.ErrNoRows)
}
