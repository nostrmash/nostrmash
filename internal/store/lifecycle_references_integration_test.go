package store_test

import (
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

func TestLifecycleReportProjectionReservesExactEnforcementSource(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	policy := lifecycleFixturePolicy(t, 1, "balanced", "")
	proposed, err := store.ProposeLifecyclePolicy(ctx, pool, policy, store.LifecycleProposalRef{})
	if err != nil {
		t.Fatal(err)
	}
	trial, err := store.NewPostgresStore(pool).InstallProposedLifecycleRehearsal(ctx, nil, proposed.Proposed.LifecycleProposalRef)
	if err != nil {
		t.Fatal(err)
	}
	worker, err := derivation.NewHandlers(pool).WithReportEvidenceRehearsal(trial)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	target, note := lifecycleSigned(t, 1, now, "a report target is not a request for durable proof")
	lifecycleIngest(t, trial, note, now, "canonical", true)
	report, proof := lifecycleSigned(t, 1984, now, "scoped report proof", []string{"e", target, "spam"})
	lifecycleIngest(t, trial, proof, now, "canonical", true)
	if err := worker.ProjectReportTargets(ctx, report); err == nil {
		t.Fatal("an absent enforcement custodian did not stop projection")
	}
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM report_targets WHERE report_event_id=$1", report)
	seed := sha256.Sum256([]byte("fixture reporting custodian"))
	key := ed25519.NewKeyFromSeed(seed[:]).Public().(ed25519.PublicKey)
	if _, err := pool.Exec(ctx, `INSERT INTO lifecycle_evidence_owners(owner,public_key,pin_limit)
		VALUES ('enforcement',$1,1)`, []byte(key)); err != nil {
		t.Fatal(err)
	}
	// Force the target write to fail after custody has reserved the source.
	// The same transaction must roll back both the pin and its quota charges.
	if _, err := pool.Exec(ctx, `ALTER TABLE report_targets ADD CONSTRAINT fixture_report_projection_failure CHECK (false)`); err != nil {
		t.Fatal(err)
	}
	var pgErr *pgconn.PgError
	if err := worker.ProjectReportTargets(ctx, report); !errors.As(err, &pgErr) || pgErr.Code != "23514" || pgErr.ConstraintName != "fixture_report_projection_failure" {
		t.Fatalf("expected the injected report projection error after reservation: %v", err)
	}
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM lifecycle_reference_reservations WHERE event_id=$1", report)
	assertLifecycleCount(t, pool, 0, "SELECT reference_count FROM lifecycle_policy_state WHERE singleton")
	assertLifecycleCount(t, pool, 0, "SELECT reference_count FROM lifecycle_evidence_owners WHERE owner='enforcement'")
	if _, err := pool.Exec(ctx, `ALTER TABLE report_targets DROP CONSTRAINT fixture_report_projection_failure`); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := worker.ProjectReportTargets(ctx, report); err != nil {
			t.Fatal(err)
		}
	}
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM report_targets WHERE report_event_id=$1 AND target_value=$2", report, target)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM lifecycle_reference_reservations WHERE event_id=$1 AND owner='enforcement'", report)
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM lifecycle_reference_reservations WHERE event_id=$1", target)
	assertLifecycleCount(t, pool, 1, "SELECT reference_count FROM lifecycle_policy_state WHERE singleton")
	_, err = pool.Exec(ctx, "DELETE FROM events WHERE id=$1", report)
	if !errors.As(err, &pgErr) || pgErr.Code != "23001" || pgErr.ConstraintName != "lifecycle_reference_reservations_event_id_fkey" {
		t.Fatalf("report source lacked restrictive protection: %v", err)
	}
	second, secondProof := lifecycleSigned(t, 1984, now, "another report must not exceed the proof quota", []string{"e", target, "spam"})
	lifecycleIngest(t, trial, secondProof, now, "canonical", true)
	if err := worker.ProjectReportTargets(ctx, second); err == nil {
		t.Fatal("report projection ignored the enforcement quota")
	}
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM report_targets WHERE report_event_id=$1", second)
}

func TestLifecycleReservationsFenceConcurrentCanonicalRetirement(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	now := time.Now().UTC()
	trial := openLifecycleFixture(t, pool, nil, 1, "balanced", "", false)
	first, raw := lifecycleSigned(t, 1, now.AddDate(0, 0, -100), "reference already protected")
	second, rawSecond := lifecycleSigned(t, 1, now.AddDate(0, 0, -100), "candidate currently being retired")
	lifecycleIngest(t, trial, raw, now.AddDate(0, 0, -100), "canonical", true)
	lifecycleIngest(t, trial, rawSecond, now.AddDate(0, 0, -100), "canonical", true)
	seed := sha256.Sum256([]byte("fixture reference producer"))
	key := ed25519.NewKeyFromSeed(seed[:]).Public().(ed25519.PublicKey)
	if _, err := pool.Exec(ctx, `INSERT INTO lifecycle_evidence_owners(owner, public_key, pin_limit) VALUES ('creator',$1,1)`, []byte(key)); err != nil {
		t.Fatal(err)
	}
	ref := strings.Repeat("a", 64)
	id, err := store.ReserveLifecycleReference(ctx, pool, "creator", ref, first)
	if err != nil || id == 0 {
		t.Fatalf("reserve: %d %v", id, err)
	}
	if retry, err := store.ReserveLifecycleReference(ctx, pool, "creator", ref, first); err != nil || retry != id {
		t.Fatalf("reservation retry: %d %v", retry, err)
	}
	if _, err := store.ReserveLifecycleReference(ctx, pool, "creator", ref, second); err == nil {
		t.Fatal("an in-use reference identity was rebound")
	}
	if _, err := store.ReserveLifecycleReference(ctx, pool, "creator", strings.Repeat("b", 64), second); err == nil {
		t.Fatal("reference exceeded the registered owner quota")
	}
	preview, err := retention.New(pool).PreviewLifecycle(ctx, retention.LifecyclePreviewRequest{
		Generation: 1, AsOf: now, Days: 90, Limit: 16,
	})
	if err != nil || preview.Protected["explicit"] != 1 {
		t.Fatalf("audit did not report reserved custody: %+v %v", preview, err)
	}
	_, err = pool.Exec(ctx, `DELETE FROM events WHERE id=$1`, first)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23001" || pgErr.ConstraintName != "lifecycle_reference_reservations_event_id_fkey" {
		t.Fatalf("reserved canonical proof was not protected by a foreign key: %v", err)
	}
	if err := store.ReleaseLifecycleReference(ctx, pool, "creator", id); err != nil {
		t.Fatal(err)
	}
	deletion, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = deletion.Rollback(ctx) }()
	if _, err := deletion.Exec(ctx, `DELETE FROM events WHERE id=$1`, second); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReserveLifecycleReference(ctx, pool, "creator", ref, second); !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
		t.Fatalf("reservation did not refuse a concurrent retirement: %v", err)
	}
	if err := deletion.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReserveLifecycleReference(ctx, pool, "creator", ref, second); !errors.As(err, &pgErr) || pgErr.Code != "23503" {
		t.Fatalf("reservation acknowledged an absent canonical proof: %v", err)
	}
	replacement, err := store.ReserveLifecycleReference(ctx, pool, "creator", ref, first)
	if err != nil || replacement == id {
		t.Fatalf("replacement reused a released receipt: %d %v", replacement, err)
	}
	if err := store.ReleaseLifecycleReference(ctx, pool, "creator", id); err != nil {
		t.Fatal(err)
	}
	assertLifecycleCount(t, pool, 1, "SELECT reference_count FROM lifecycle_policy_state WHERE singleton")
	assertLifecycleCount(t, pool, 1, "SELECT reference_count FROM lifecycle_evidence_owners WHERE owner='creator'")
}

func TestLifecycleEnforcementProofDoesNotStarveUntrustedReportPurge(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	now := time.Now().UTC()
	observed := now.AddDate(0, 0, -100)
	trial := openLifecycleFixture(t, pool, nil, 1, "balanced", "", false)
	target := strings.Repeat("d", 64)
	protected, firstProof := lifecycleSigned(t, 1984, observed.Add(-time.Hour), "case evidence", []string{"e", target, "spam"})
	ordinary, secondProof := lifecycleSigned(t, 1984, observed, "ordinary report", []string{"e", target, "spam"})
	lifecycleIngest(t, trial, firstProof, observed, "canonical", true)
	lifecycleIngest(t, trial, secondProof, observed, "canonical", true)
	if _, err := pool.Exec(ctx, `UPDATE jobs SET status='succeeded', finished_at=clock_timestamp()`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed) VALUES ($1,1,false)`, strings.Repeat("c", 64)); err != nil {
		t.Fatal(err)
	}
	seed := sha256.Sum256([]byte("fixture reporting authority"))
	key := ed25519.NewKeyFromSeed(seed[:]).Public().(ed25519.PublicKey)
	if _, err := pool.Exec(ctx, `INSERT INTO lifecycle_evidence_owners(owner,public_key,pin_limit) VALUES ('enforcement',$1,1)`, []byte(key)); err != nil {
		t.Fatal(err)
	}
	reservation, err := store.ReserveLifecycleReference(ctx, pool, "enforcement", strings.Repeat("b", 64), protected)
	if err != nil {
		t.Fatal(err)
	}
	purge := store.NewPostgresStore(pool).Retention
	cutoff := now.AddDate(0, 0, -90)
	if count, err := purge.PurgeUntrustedAuthorEvents(ctx, cutoff, cutoff, 1); err != nil || count != 1 {
		t.Fatalf("retire one ordinary report: %d %v", count, err)
	}
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", protected)
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", ordinary)
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM lifecycle_reference_reservations WHERE event_id=$1", target)
	if err := store.ReleaseLifecycleReference(ctx, pool, "enforcement", reservation); err != nil {
		t.Fatal(err)
	}
	if count, err := purge.PurgeUntrustedAuthorEvents(ctx, cutoff, cutoff, 1); err != nil || count != 1 {
		t.Fatalf("retire released report: %d %v", count, err)
	}
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", protected)
}
