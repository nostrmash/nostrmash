package trust

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nostrmash/nostrmash/internal/qualification"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// QualifiedAudiencePolicy identifies the independent shadow electorate. It
// includes valid, non-spam pubkeys at genuine seed distance zero through three.
const QualifiedAudiencePolicy = "local-qualified-genuine-v1"

const (
	qualificationFreshness   = 2 * time.Hour
	qualificationBudget      = 3 * time.Minute
	qualificationVoterLimit  = 500_000
	qualificationTargetLimit = 2_000_000
	qualificationBatchSize   = 64
	qualificationBatchLimit  = 8
)

type QualifiedAudienceProgress struct {
	Generation  int64
	Phase       string
	Reconciled  int
	Voters      int64
	Targets     int64
	DirtyBefore int
	Electorate  time.Duration
	Aggregation time.Duration
	Repair      time.Duration
}

type qualifiedAudienceState struct {
	generation        int64
	phase             string
	snapshot          *time.Time
	expired           bool
	invalidated       bool
	sealed            bool
	moderationChanged bool
}

type qualificationPublisher struct {
	conn             *pgxpool.Conn
	shadowDeadline   time.Time
	shadowGeneration int64
	publicScope      string
	lifecyclePin     string
	repairDeadline   time.Time
}

// AdvanceQualifiedAudience runs one bounded work slice. The single publisher
// session fences concurrent workers, and durable phases fence visibility.
// Regular graph writes continue during the aggregate and repair batches.
func (s *Trust) AdvanceQualifiedAudience(ctx context.Context) (QualifiedAudienceProgress, error) {
	ctx, cancel := context.WithTimeout(ctx, qualificationBudget)
	defer cancel()
	return s.withQualificationPublisher(ctx, func(p *qualificationPublisher) (QualifiedAudienceProgress, error) {
		return p.advance(ctx)
	})
}

// AdvancePublicQualification advances one resumable, resource-limited slice.
// Publication uses the existing durable phases and a single sparse count set.
// The caller supplies the configured lifecycle pin, never a request parameter.
func (s *Trust) AdvancePublicQualification(ctx context.Context, pin string) (QualifiedAudienceProgress, error) {
	ctx, cancel := context.WithTimeout(ctx, qualificationBudget)
	defer cancel()
	return s.withQualificationPublisher(ctx, func(p *qualificationPublisher) (QualifiedAudienceProgress, error) {
		p.lifecyclePin = pin
		if err := p.conn.QueryRow(ctx, "SELECT "+qualification.ScopeSQL).Scan(&p.publicScope); err != nil {
			return QualifiedAudienceProgress{}, fmt.Errorf("read qualification scope: %w", err)
		}
		return p.advance(ctx)
	})
}

func (p *qualificationPublisher) checkScope(ctx context.Context, tx pgx.Tx) error {
	var valid bool
	if err := tx.QueryRow(ctx, `SELECT COALESCE(digest,'')=$1 AND `+qualification.ScopeSQL+`=$2
     FROM lifecycle_claim_canonical_write()`, p.lifecyclePin, p.publicScope).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return fmt.Errorf("qualification authority changed")
	}
	return nil
}

func (s *Trust) withQualificationPublisher(ctx context.Context, work func(*qualificationPublisher) (QualifiedAudienceProgress, error)) (QualifiedAudienceProgress, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return QualifiedAudienceProgress{}, err
	}
	defer conn.Release()
	var locked bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(15704, 1)`).Scan(&locked); err != nil {
		// If cancellation interrupted lock acquisition after the server took
		// the lock, do not return that session to the pool.
		destroyQualificationSession(conn)
		return QualifiedAudienceProgress{}, err
	}
	if !locked {
		return QualifiedAudienceProgress{}, nil
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var unlocked bool
		if err := conn.QueryRow(unlockCtx, `SELECT pg_advisory_unlock(15704, 1)`).Scan(&unlocked); err != nil || !unlocked {
			destroyQualificationSession(conn)
		}
	}()
	return work(&qualificationPublisher{conn: conn})
}

func destroyQualificationSession(conn *pgxpool.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = conn.Hijack().Close(ctx)
}

func (p *qualificationPublisher) advance(ctx context.Context) (QualifiedAudienceProgress, error) {
	var s qualifiedAudienceState
	var policy string
	err := p.conn.QueryRow(ctx, `
		SELECT p.generation,p.phase,p.snapshot_at,
		       COALESCE(p.expires_at <= now(),false),p.invalidated,
		       EXISTS (SELECT 1 FROM qualified_audience_count_seal c WHERE c.generation = p.generation),
		       p.moderation_revision IS NOT NULL AND p.moderation_revision <> m.revision, coalesce(p.policy,'')
		FROM qualified_audience_publication p JOIN qualified_audience_moderation m USING (singleton)
		WHERE p.singleton
	`).Scan(&s.generation, &s.phase, &s.snapshot, &s.expired, &s.invalidated, &s.sealed, &s.moderationChanged, &policy)
	if err != nil {
		return QualifiedAudienceProgress{}, fmt.Errorf("read qualification phase: %w", err)
	}
	progress := QualifiedAudienceProgress{Generation: s.generation, Phase: s.phase}
	if p.publicScope != "" && s.phase != "disabled" && policy != p.publicScope {
		// Do not resume a shadow or adopt another authority's partial counts.
		return progress, fmt.Errorf("pause previous qualification scope before publication")
	}
	if !p.shadowDeadline.IsZero() {
		if p.shadowGeneration == 0 && s.phase != "disabled" {
			return progress, fmt.Errorf("qualification shadow requires a disabled publication")
		}
		if p.shadowGeneration != 0 && (s.generation != p.shadowGeneration || s.phase != "draining" ||
			s.expired || s.invalidated || !s.sealed || s.moderationChanged) {
			return progress, fmt.Errorf("qualification shadow generation changed or lost its seal")
		}
	}
	if s.phase == "disabled" || s.expired || s.phase == "ready" || s.moderationChanged {
		var snapshot *time.Time
		if err := p.conn.QueryRow(ctx, `
			SELECT max(g.refreshed_at)
			FROM trust_seeds seed
			JOIN trust_graph_snapshot g ON g.pubkey=seed.pubkey
			WHERE seed.is_active AND g.is_seed AND g.genuine_min_hops=0
			  AND g.refreshed_at > now() - make_interval(secs => $1)
		`, qualificationFreshness.Seconds()).Scan(&snapshot); err != nil {
			return progress, fmt.Errorf("find genuine qualification snapshot: %w", err)
		}
		if snapshot != nil && (s.snapshot == nil || snapshot.After(*s.snapshot) || s.moderationChanged) {
			// A rebuild hides every count until the entire dirty queue drains.
			// If we cannot finish that queue in one slice, first use the
			// ordinary repair path on the still valid generation. Readers
			// continue to withhold each dirty target. Reserve the entire
			// second half of the existing lifetime for replacement even if
			// churn never stops. Never defer revalidation or a shadow build.
			var catchUp bool
			if p.publicScope != "" && s.phase == "ready" && s.sealed && !s.invalidated && !s.expired && !s.moderationChanged {
				err := p.conn.QueryRow(ctx, `SELECT EXISTS (
					SELECT 1 FROM read_qualified_follower_count(NULL::text,true)
					WHERE status='ready' AND generation=$1
					  AND expires_at > now() + make_interval(secs => $2)
				) AND EXISTS (
					SELECT 1 FROM qualified_audience_dirty_targets LIMIT 1 OFFSET $3
				)`, s.generation, (qualificationFreshness / 2).Seconds(), qualificationBatchLimit*qualificationBatchSize).Scan(&catchUp)
				if err != nil {
					return progress, fmt.Errorf("check qualification refresh headroom: %w", err)
				}
			}
			if !catchUp {
				next, err := p.start(ctx, *snapshot, s)
				if err != nil || next == 0 {
					return progress, err
				}
				if !p.shadowDeadline.IsZero() {
					p.shadowGeneration = next
				}
				progress.Generation = next
				progress.Phase = "preparing"
				s = qualifiedAudienceState{generation: next, phase: "preparing", snapshot: snapshot}
			}
		} else if s.phase == "disabled" || s.expired || s.moderationChanged {
			return progress, nil
		}
	}
	if s.phase == "preparing" {
		started := time.Now()
		voters, err := p.pin(ctx, *s.snapshot)
		progress.Voters = voters
		progress.Electorate = time.Since(started)
		if err != nil {
			return progress, err
		}
		progress.Phase = "building"
		s.phase = "building"
	}
	if s.phase == "building" || s.invalidated || !s.sealed {
		if s.phase != "building" || s.invalidated {
			ok, err := p.resetBuild(ctx)
			if err != nil || !ok {
				return progress, err
			}
		}
		progress.Phase = "building"
		started := time.Now()
		targets, err := p.aggregate(ctx, s.generation)
		progress.Targets = targets
		progress.Aggregation = time.Since(started)
		if err != nil {
			return progress, err
		}
		progress.Phase = "draining"
	}
	if (!p.shadowDeadline.IsZero() && p.shadowGeneration != 0) || p.publicScope != "" {
		var dirty int
		if err := p.conn.QueryRow(ctx, `
			SELECT count(*) FROM (SELECT pubkey FROM qualified_audience_dirty_targets ORDER BY pubkey LIMIT 16385) d
		`).Scan(&dirty); err != nil {
			return progress, err
		}
		progress.DirtyBefore = dirty
		if dirty > 16384 {
			return progress, fmt.Errorf("qualification shadow dirty-target ceiling exceeded")
		}
	}
	if err := p.drain(ctx, &progress, 0, ""); err != nil {
		return progress, err
	}
	if progress.Phase == "draining" {
		ready, err := p.publish(ctx, progress.Generation)
		if err != nil {
			return progress, err
		}
		if ready {
			progress.Phase = "ready"
		}
	}
	return progress, nil
}

func (p *qualificationPublisher) transaction(ctx context.Context, isolation pgx.TxIsoLevel, work func(pgx.Tx) error) error {
	tx, err := p.conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: isolation})
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout='2s'; SET LOCAL statement_timeout='150s';
		SET LOCAL work_mem='32MB'`); err != nil {
		return err
	}
	if !p.repairDeadline.IsZero() {
		// The server must release repair work even if a disconnected
		// supervisor's cancellation cannot reach its active statement.
		remaining := time.Until(p.repairDeadline).Milliseconds()
		if remaining < 1 {
			return context.DeadlineExceeded
		}
		if _, err := tx.Exec(ctx, "SELECT set_config('statement_timeout',$1,true)", fmt.Sprintf("%dms", remaining)); err != nil {
			return err
		}
	}
	if p.publicScope != "" {
		if err := p.checkScope(ctx, tx); err != nil {
			return err
		}
	}
	if !p.shadowDeadline.IsZero() || p.publicScope != "" {
		if err := configureQualificationShadowTransaction(ctx, tx); err != nil {
			return err
		}
	}
	if err := work(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (p *qualificationPublisher) fence(ctx context.Context, work func(pgx.Tx) error) error {
	return p.transaction(ctx, pgx.ReadCommitted, func(tx pgx.Tx) error {
		var locked bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(15704, 2)`).Scan(&locked); err != nil || !locked {
			return err
		}
		return work(tx)
	})
}

func (p *qualificationPublisher) start(ctx context.Context, snapshot time.Time, previous qualifiedAudienceState) (int64, error) {
	var generation int64
	policy := QualifiedAudiencePolicy
	if p.publicScope != "" {
		policy = p.publicScope
	}
	expired := p.publicScope != "" && previous.expired && previous.phase != "disabled"
	if expired {
		// Limit the entire transition, including the publication row lock.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 250*time.Millisecond)
		defer cancel()
	}
	err := p.fence(ctx, func(tx pgx.Tx) error {
		if previous.phase == "disabled" {
			// A disabled read-committed writer skips the advisory fence. Wait
			// for a naturally idle boundary by trying the table lock without
			// waiting while holding the exclusive publisher fence.
			if _, err := tx.Exec(ctx, `LOCK TABLE follower_edges IN SHARE ROW EXCLUSIVE MODE NOWAIT`); err != nil {
				return err
			}
		}
		if expired {
			if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout='150ms'"); err != nil {
				return err
			}
		}
		err := tx.QueryRow(ctx, `
			UPDATE qualified_audience_publication
			SET generation=generation+1, phase='preparing', snapshot_at=$1, policy=$3,
			    electorate_at=NULL, moderation_revision=NULL, expires_at=$2, published_at=NULL, invalidated=false
			WHERE singleton AND generation=$4 AND phase=$5
			    AND (NOT $6::boolean OR (policy=$3 AND expires_at <= statement_timestamp()
				         AND $1 <= statement_timestamp() AND $2 > statement_timestamp()))
			RETURNING generation
		`, snapshot, p.expiry(snapshot), policy, previous.generation, previous.phase, expired).Scan(&generation)
		if err != nil || !expired {
			return err
		}

		// Expiry stopped change capture. Only a full aggregate can serve the
		// new epoch. Under the exclusive graph writer fence all old marks
		// predate that aggregate. Commit their retirement with preparing,
		// never independently. Post-fence writers still mark every edit.
		var excess bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM qualified_audience_dirty_targets OFFSET 16384 LIMIT 1)`).Scan(&excess); err != nil {
			return err
		}
		if excess {
			return fmt.Errorf("expired qualification dirty-target ceiling exceeded")
		}
		_, err = tx.Exec(ctx, `DELETE FROM qualified_audience_dirty_targets`)
		return err
	})
	if qualificationLockUnavailable(err) {
		return 0, nil
	}
	return generation, err
}

func qualificationLockUnavailable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55P03"
}

const genuineQualificationSnapshotSQL = `
			SELECT max(g.refreshed_at), count(*) > 0 AND
			    bool_and(g.genuine_min_hops IS NOT DISTINCT FROM 0 AND g.is_seed IS TRUE)
			    AND min(g.refreshed_at)=max(g.refreshed_at)
			    AND NOT EXISTS (
			        SELECT 1 FROM trust_graph_snapshot removed
			        WHERE removed.is_seed AND removed.genuine_min_hops=0
			          AND NOT EXISTS (
			              SELECT 1 FROM trust_seeds active
			              WHERE active.pubkey=removed.pubkey AND active.is_active
			          )
			    )
			FROM trust_seeds seed LEFT JOIN trust_graph_snapshot g ON g.pubkey=seed.pubkey
			WHERE seed.is_active
		`

func (p *qualificationPublisher) pin(ctx context.Context, snapshot time.Time) (int64, error) {
	var voters int64
	err := p.transaction(ctx, pgx.RepeatableRead, func(tx pgx.Tx) error {
		var latest *time.Time
		var valid bool
		if err := tx.QueryRow(ctx, genuineQualificationSnapshotSQL).Scan(&latest, &valid); err != nil {
			return err
		}
		if !valid || latest == nil || latest.Before(snapshot) {
			return fmt.Errorf("qualification requires a complete genuine seed snapshot")
		}
		// Pin one electorate under the existing repeatable-read snapshot.
		// Membership changes are disjoint. Retaining unchanged rows avoids
		// rewriting the entire logged voter set on every generation.
		err := tx.QueryRow(ctx, `
			WITH eligible AS MATERIALIZED (
				SELECT g.pubkey
				FROM trust_graph_snapshot g
				WHERE g.refreshed_at=$1 AND g.genuine_min_hops BETWEEN 0 AND 3
				  AND g.pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
				  AND NOT EXISTS (SELECT 1 FROM spam_accounts sa WHERE sa.pubkey=g.pubkey)
				LIMIT $2
			), removed AS (
				DELETE FROM qualified_audience_voters v
				WHERE NOT EXISTS (SELECT FROM eligible e WHERE e.pubkey=v.pubkey)
			), added AS (
				INSERT INTO qualified_audience_voters(pubkey)
				SELECT e.pubkey FROM eligible e
				WHERE NOT EXISTS (SELECT FROM qualified_audience_voters v WHERE v.pubkey=e.pubkey)
			)
			SELECT count(*) FROM eligible
		`, *latest, qualificationVoterLimit+1).Scan(&voters)
		if err != nil {
			return err
		}
		if voters > qualificationVoterLimit {
			return fmt.Errorf("qualification voter ceiling exceeded: %d", qualificationVoterLimit)
		}
		_, err = tx.Exec(ctx, `
			UPDATE qualified_audience_publication SET phase='building', snapshot_at=$1,
			    electorate_at=now(), expires_at=$2,
			    moderation_revision=(SELECT revision FROM qualified_audience_moderation WHERE singleton)
			WHERE singleton
		`, *latest, p.expiry(*latest))
		return err
	})
	return voters, err
}

func (p *qualificationPublisher) resetBuild(ctx context.Context) (bool, error) {
	var reset bool
	err := p.fence(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			UPDATE qualified_audience_publication SET phase='building', published_at=NULL,
			    invalidated=false WHERE singleton
		`)
		reset = err == nil
		return err
	})
	return reset, err
}

func (p *qualificationPublisher) aggregate(ctx context.Context, generation int64) (int64, error) {
	var targets int64
	err := p.transaction(ctx, pgx.ReadCommitted, func(tx pgx.Tx) error {
		// DML preserves MVCC reads during the build. TRUNCATE here would
		// take access-exclusive locks and block publication status reads.
		if _, err := tx.Exec(ctx, `DELETE FROM qualified_audience_counts; DELETE FROM qualified_audience_count_seal`); err != nil {
			return err
		}
		// Keep the migration 173 predicate before grouping and LIMIT. Each
		// LIKE underscore matches one character. Reject non-lowercase-hex
		// separately to avoid a 64-fold regex repetition on every edge.
		// Both predicates can use the column statistics. A length function
		// here can underestimate the input and cause a spilling sort.
		tag, err := tx.Exec(ctx, `
			INSERT INTO qualified_audience_counts(pubkey,follower_count)
			SELECT e.followed_pubkey,count(*)
			FROM follower_edges e JOIN qualified_audience_voters v ON v.pubkey=e.follower_pubkey
			WHERE e.followed_pubkey <> e.follower_pubkey
			  AND e.followed_pubkey COLLATE "C" LIKE repeat('_',64)
			  AND e.followed_pubkey COLLATE "C" !~ '[^0-9a-f]'
			GROUP BY e.followed_pubkey
			LIMIT $1
		`, qualificationTargetLimit+1)
		if err != nil {
			return err
		}
		targets = tag.RowsAffected()
		if targets > qualificationTargetLimit {
			return fmt.Errorf("qualified audience target ceiling exceeded: %d", qualificationTargetLimit)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO qualified_audience_count_seal(generation) VALUES ($1)`, generation); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE qualified_audience_publication SET phase='draining' WHERE singleton`)
		return err
	})
	return targets, err
}

type QualificationRepairMode string

const (
	QualificationRepairFresh    QualificationRepairMode = "fresh"
	QualificationRepairDraining QualificationRepairMode = "draining"
	QualificationRepairOver     QualificationRepairMode = "over"
	QualificationRepairExpired  QualificationRepairMode = "expired"
	QualificationRepairBuilding QualificationRepairMode = "building"
)

// RepairPublicQualification only repairs the specified scoped generation.
// An expired generation stays unavailable even if the old seal was lost.
// A full rebuild must count all edges and seal the next generation.
// An oversized unfinished build can drain marks while reads are withheld.
// The aggregate still recomputes every target. Expired repair can prepare a
// verified replacement after loss of the seal or invalidation. The normal
// publisher owns electorate pinning, aggregation and publication.
// DirtyBefore saturates at 16,385.
func (s *Trust) RepairPublicQualification(ctx context.Context, pin string, generation int64, mode QualificationRepairMode) (QualifiedAudienceProgress, error) {
	if mode != QualificationRepairFresh && mode != QualificationRepairDraining && mode != QualificationRepairOver && mode != QualificationRepairExpired && mode != QualificationRepairBuilding {
		return QualifiedAudienceProgress{}, fmt.Errorf("invalid public repair mode")
	}
	if generation <= 0 {
		return QualifiedAudienceProgress{}, fmt.Errorf("positive publication generation required")
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	result, err := s.withQualificationPublisher(ctx, func(p *qualificationPublisher) (QualifiedAudienceProgress, error) {
		p.lifecyclePin = pin
		p.repairDeadline, _ = ctx.Deadline()
		progress := QualifiedAudienceProgress{Generation: generation}
		err := p.conn.QueryRow(ctx, `SELECT `+qualification.ScopeSQL+`,phase,(SELECT count(*) FROM (SELECT FROM qualified_audience_dirty_targets LIMIT 16385) d)
 FROM qualified_audience_publication WHERE singleton AND generation=$1`, generation).Scan(&p.publicScope, &progress.Phase, &progress.DirtyBefore)
		if err != nil {
			return progress, err
		}
		if p.publicScope == "" {
			return progress, fmt.Errorf("no scoped repair work")
		}
		if mode == QualificationRepairExpired && progress.DirtyBefore <= 16384 {
			return p.prepareExpiredRepair(ctx, progress)
		}
		if progress.DirtyBefore == 0 {
			return progress, fmt.Errorf("no scoped repair work")
		}
		err = p.drain(ctx, &progress, generation, mode)
		return progress, err
	})
	if err == nil && result.Reconciled == 0 && !(mode == QualificationRepairExpired && result.Generation == generation+1 && result.Phase == "preparing") {
		return result, fmt.Errorf("qualification repair made no progress")
	}
	return result, err
}

// A stale, unsealed or invalidated generation can keep the ordinary lease
// closed after the oversized queue has drained. Commit only the same bounded
// preparing transition used by normal publication, leaving all reads withheld.
func (p *qualificationPublisher) prepareExpiredRepair(ctx context.Context, progress QualifiedAudienceProgress) (QualifiedAudienceProgress, error) {
	var previousSnapshot, latest *time.Time
	var valid bool
	err := p.conn.QueryRow(ctx, `
		SELECT snapshot_at
		FROM qualified_audience_publication p
		WHERE singleton AND generation=$1 AND phase IN ('ready','draining','preparing','building')
		  AND policy=$2 AND expires_at=snapshot_at+interval '2 hours'
		  AND expires_at <= statement_timestamp()
		  AND (invalidated OR NOT EXISTS (
		      SELECT FROM qualified_audience_count_seal c WHERE c.generation=p.generation))
	`, progress.Generation, p.publicScope).Scan(&previousSnapshot)
	if errors.Is(err, pgx.ErrNoRows) {
		return progress, fmt.Errorf("expired preparation requires an invalidated or unsealed generation")
	}
	if err != nil {
		return progress, err
	}
	if err := p.conn.QueryRow(ctx, genuineQualificationSnapshotSQL).Scan(&latest, &valid); err != nil {
		return progress, err
	}
	now := time.Now()
	if !valid || latest == nil || previousSnapshot == nil || !latest.After(*previousSnapshot) ||
		latest.After(now) || !now.Before(p.expiry(*latest)) {
		return progress, fmt.Errorf("expired preparation requires a newer complete genuine seed snapshot")
	}
	next, err := p.start(ctx, *latest, qualifiedAudienceState{generation: progress.Generation, phase: progress.Phase, expired: true})
	if next > 0 && err == nil {
		progress.Generation = next
		progress.Phase = "preparing"
	}
	return progress, err
}

func (p *qualificationPublisher) drain(ctx context.Context, progress *QualifiedAudienceProgress, repairGeneration int64, mode QualificationRepairMode) error {
	for i := 0; i < qualificationBatchLimit; i++ {
		started := time.Now()
		reconciled, err := p.reconcile(ctx, repairGeneration, mode)
		progress.Repair += time.Since(started)
		if err != nil {
			return err
		}
		progress.Reconciled += reconciled
		if reconciled < qualificationBatchSize {
			break
		}
	}
	return nil
}

func (p *qualificationPublisher) reconcile(ctx context.Context, repairGeneration int64, mode QualificationRepairMode) (int, error) {
	var reconciled int
	err := p.transaction(ctx, pgx.ReadCommitted, func(tx pgx.Tx) error {
		if repairGeneration > 0 {
			var authorized bool
			err := tx.QueryRow(ctx, `
				SELECT true
				FROM qualified_audience_publication p
				JOIN qualified_audience_moderation m USING(singleton)
				WHERE p.singleton AND p.generation=$1 AND p.policy=$2
				  AND CASE
				    WHEN $3='expired' THEN p.expires_at <= clock_timestamp()
				      AND p.phase IN ('ready','draining','preparing','building')
				    WHEN $3='building' THEN p.expires_at > clock_timestamp()+interval '4 seconds'
				      AND p.phase IN ('preparing','building') AND NOT p.invalidated AND p.published_at IS NULL
				      AND NOT EXISTS (SELECT FROM qualified_audience_count_seal c WHERE c.generation=p.generation)
				    ELSE p.expires_at > clock_timestamp()+interval '4 seconds'
				      AND p.phase IN ('ready','draining') AND ($3<>'draining' OR p.phase='draining')
				      AND p.moderation_revision=m.revision AND NOT p.invalidated
				      AND EXISTS (SELECT FROM qualified_audience_count_seal c
				                  WHERE c.generation=p.generation FOR SHARE)
				    END
				FOR SHARE OF p,m
			`, repairGeneration, p.publicScope, string(mode)).Scan(&authorized)
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("qualified audience repair fence changed")
			}
			if err != nil {
				return err
			}
		}
		// The claimed revisions and edge counts use the same statement
		// snapshot. Clearing by revision makes committed concurrent mutations
		// remain pending, including an update waiting on a dirty row lock.
		// Edge writers can already hold a different target in this batch.
		// Lock only at clear time, after the bounded selection. A skipped
		// target keeps its marker and its count stays hidden until repaired.
		return tx.QueryRow(ctx, claimAudienceSQL+`WHERE CASE
				  WHEN $2 IN ('expired','building','over') THEN
				    EXISTS (SELECT FROM qualified_audience_dirty_targets OFFSET 16384 LIMIT 1)
				  WHEN $2='draining' THEN
				    NOT EXISTS (SELECT FROM qualified_audience_dirty_targets OFFSET 16384 LIMIT 1)
				  ELSE true END`+reconcileAudienceSQL, qualificationBatchSize, string(mode)).Scan(&reconciled)
	})
	return reconciled, err
}

// RepairContactBurstTx restores the graph writer's backlog limit under the
// publication guard. The normal publisher drains the remaining markers, and
// per-author reads withhold their counts until that reconciliation commits.
func RepairContactBurstTx(ctx context.Context, tx pgx.Tx, author string, previous, next []string, dirtyLimit int) (bool, error) {
	if err := restrictQualificationResources(ctx, tx); err != nil {
		return false, err
	}
	var valid bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(15704,1)
 AND EXISTS (SELECT FROM qualified_audience_voters WHERE pubkey=$1)
 AND EXISTS (SELECT FROM qualified_audience_publication p JOIN qualified_audience_moderation m USING(singleton)
 JOIN qualified_audience_count_seal c ON c.generation=p.generation
 WHERE p.phase='ready' AND NOT p.invalidated AND p.expires_at>clock_timestamp()
 AND p.moderation_revision=m.revision AND p.policy=`+qualification.ScopeSQL+`)`, author).Scan(&valid); err != nil || !valid {
		return false, err
	}
	// Both lists are sorted, unique and exclude the author.
	var changed []string
	for len(previous) > 0 || len(next) > 0 {
		switch {
		case len(next) == 0 || len(previous) > 0 && previous[0] < next[0]:
			changed = append(changed, previous[0])
			previous = previous[1:]
		case len(previous) == 0 || next[0] < previous[0]:
			changed = append(changed, next[0])
			next = next[1:]
		default:
			previous, next = previous[1:], next[1:]
		}
	}
	// Bound the count by the most work this swap can lawfully repair. Leave
	// unrelated dirt intact, including marks committed during the swap.
	var dirty int
	if err := tx.QueryRow(ctx, `
        SELECT count(*) FROM (SELECT FROM qualified_audience_dirty_targets LIMIT $1) d
        `, dirtyLimit+len(changed)+1).Scan(&dirty); err != nil {
		return false, err
	}
	excess := dirty - dirtyLimit
	if excess <= 0 {
		return true, nil
	}
	if excess > len(changed) {
		return false, nil
	}
	var repaired int
	err := tx.QueryRow(ctx, claimAudienceSQL+`WHERE pubkey=ANY($2::text[])`+reconcileAudienceSQL, excess, changed).Scan(&repaired)
	return repaired == excess, err
}

// Keep each caller's authority in the claim. Counts and revision-fenced
// clears share that same statement snapshot in both paths.
const claimAudienceSQL = `
			WITH claimed AS MATERIALIZED (
				SELECT pubkey, revision FROM qualified_audience_dirty_targets
				`

const reconcileAudienceSQL = `
				ORDER BY pubkey LIMIT $1
			), counts AS MATERIALIZED (
				SELECT c.pubkey,c.revision, (
					SELECT count(*)
					FROM follower_edges e JOIN qualified_audience_voters v ON v.pubkey=e.follower_pubkey
					WHERE e.followed_pubkey=c.pubkey AND e.follower_pubkey<>c.pubkey
				) AS follower_count
				FROM claimed c
			), positive AS (
				INSERT INTO qualified_audience_counts(pubkey,follower_count)
				SELECT pubkey,follower_count FROM counts WHERE follower_count>0
				ON CONFLICT (pubkey) DO UPDATE SET follower_count=EXCLUDED.follower_count
			), zero AS (
				DELETE FROM qualified_audience_counts c USING counts a
				WHERE c.pubkey=a.pubkey AND a.follower_count=0
			), clearable AS MATERIALIZED (
				SELECT a.pubkey,a.revision
				FROM counts a
				JOIN qualified_audience_dirty_targets d
				  ON d.pubkey=a.pubkey AND d.revision=a.revision
				FOR UPDATE OF d SKIP LOCKED
			), cleared AS (
				DELETE FROM qualified_audience_dirty_targets d USING clearable a
				WHERE d.pubkey=a.pubkey AND d.revision=a.revision
				RETURNING d.pubkey
			)
			SELECT count(*) FROM cleared
		`

func (p *qualificationPublisher) publish(ctx context.Context, generation int64) (bool, error) {
	var published bool
	err := p.fence(ctx, func(tx pgx.Tx) error {
		var moderationRevision int64
		if err := tx.QueryRow(ctx, `SELECT revision FROM qualified_audience_moderation WHERE singleton FOR SHARE NOWAIT`).Scan(&moderationRevision); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `
			UPDATE qualified_audience_publication p
			SET phase='ready', published_at=now()
			WHERE p.singleton AND p.generation=$1 AND p.phase='draining' AND NOT p.invalidated
			  AND p.expires_at > now() AND p.moderation_revision=$2
			  AND EXISTS (SELECT 1 FROM qualified_audience_count_seal s WHERE s.generation=p.generation)
			  AND NOT EXISTS (SELECT 1 FROM qualified_audience_dirty_targets)
		`, generation, moderationRevision)
		published = tag.RowsAffected() == 1
		return err
	})
	if qualificationLockUnavailable(err) {
		return false, nil
	}
	return published, err
}
