package store_test

import (
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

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
