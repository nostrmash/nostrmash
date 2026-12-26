package nip05

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestVerificationAndSearchLifecycle(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "NIP-05 search lifecycle"), "nip05search")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	private, public := btcec.PrivKeyFromBytes([]byte("disposable nip05 test signing key"))
	pubkey := hex.EncodeToString(schnorr.SerializePubKey(public))
	const content = `{"name":"Fixture","nip05":"old@fixture.invalid"}`
	createdAt := time.Now().Unix()
	unsigned, err := json.Marshal([]any{0, pubkey, createdAt, 0, [][]string{}, content})
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(unsigned)
	id := hex.EncodeToString(hash[:])
	sig, err := schnorr.Sign(private, hash[:])
	if err != nil {
		t.Fatal(err)
	}
	signature := hex.EncodeToString(sig.Serialize())
	exec(`INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
		VALUES ($1,$2,$3,0,$4,$5,jsonb_build_object('id',$1::text,'pubkey',$2::text,
		'created_at',$3::bigint,'kind',0,'sig',$4::text,'content',$5::text,'tags','[]'::jsonb))`,
		id, pubkey, createdAt, signature, content)
	exec(`INSERT INTO profiles_latest(pubkey,metadata_event_id,metadata_created_at,derivation_version,name)
		VALUES ($1,$2,$3,1,'Fixture')`, pubkey, id, createdAt)
	exec(`INSERT INTO nip05_verifications(pubkey,nip05,domain,status,next_check_at)
		VALUES ($1,'old@fixture.invalid','fixture.invalid','pending',now())`, pubkey)

	exec(`ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only;
		ALTER TABLE pending_meilisearch_syncs ENABLE TRIGGER lifecycle_write_barrier`)
	act := func(generation int64, digit string) lifecycle.Effective {
		digest := strings.Repeat(digit, 64)
		exec(`INSERT INTO lifecycle_policy_generations(generation,digest,effective_policy)
			VALUES ($1,$2,jsonb_build_object('generation',$1::bigint,'digest',$2::text,'version',1,'application','preview'))`, generation, digest)
		exec(`UPDATE lifecycle_policy_state SET active_generation=$1,active_digest=$2 WHERE singleton`, generation, digest)
		return lifecycle.Effective{Generation: uint64(generation), Digest: digest}
	}
	assertState := func(want string, wantPending int) {
		t.Helper()
		var status string
		var pending int
		err := pool.QueryRow(ctx, `SELECT v.status, (SELECT count(*) FROM pending_meilisearch_syncs WHERE event_id=$2)
			FROM nip05_verifications v WHERE v.pubkey=$1`, pubkey, id).Scan(&status, &pending)
		if err != nil || status != want || pending != wantPending {
			t.Errorf("verification=%q, dirty rows=%d, err=%v; want %q and %d", status, pending, err, want, wantPending)
		}
	}
	first := act(1, "1")
	oldCtx := lifecycle.WithServingGeneration(ctx, first)
	claims, err := claimDue(ctx, pool, 1)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claim: %v, %v", claims, err)
	}
	result := Result{Status: StatusVerified}
	var pgErr *pgconn.PgError
	if err := storeResult(ctx, pool, claims[0], result, time.Hour); !errors.As(err, &pgErr) || pgErr.Code != "55000" {
		t.Fatalf("unbound enqueue: %v", err)
	}
	assertState(StatusPending, 0)

	// A policy cutover after the claim and network request fences the old worker.
	second := act(2, "2")
	if err := storeResult(oldCtx, pool, claims[0], result, time.Hour); err == nil {
		t.Error("stale writer succeeded")
	}
	assertState(StatusPending, 0)
	newCtx := lifecycle.WithServingGeneration(ctx, second)
	exec(`UPDATE nip05_verifications SET next_check_at=now() WHERE pubkey=$1`, pubkey)
	retry, err := claimDue(newCtx, pool, 1)
	if err != nil || len(retry) != 1 {
		t.Fatalf("reclaim: %v, %v", retry, err)
	}
	if err := storeResult(newCtx, pool, claims[0], result, time.Hour); err != nil {
		t.Fatal(err)
	}
	assertState(StatusPending, 0)

	// A different enqueue failure must also roll back and preserve the claim fence.
	exec(`ALTER TABLE pending_meilisearch_syncs ADD CONSTRAINT fixture_reject_enqueue CHECK (kind <> 0)`)
	if err := storeResult(newCtx, pool, retry[0], result, time.Hour); !errors.As(err, &pgErr) || pgErr.Code != "23514" {
		t.Errorf("injected enqueue failure: %v", err)
	}
	assertState(StatusPending, 0)
	exec(`ALTER TABLE pending_meilisearch_syncs DROP CONSTRAINT fixture_reject_enqueue`)

	if err := storeResult(newCtx, pool, retry[0], result, time.Hour); err != nil {
		t.Fatal(err)
	}
	assertState(StatusVerified, 1)
	if err := SchedulePending(oldCtx, pool, pubkey, "new@fixture.invalid"); err == nil {
		t.Error("stale scheduler changed the verified identifier")
	}
	assertState(StatusVerified, 1)
	if err := SchedulePending(newCtx, pool, pubkey, "new@fixture.invalid"); err != nil {
		t.Fatal(err)
	}
	assertState(StatusPending, 1)
	if err := SchedulePending(newCtx, pool, pubkey, ""); err != nil {
		t.Fatal(err)
	}
	var remaining int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nip05_verifications WHERE pubkey=$1`, pubkey).Scan(&remaining); err != nil || remaining != 0 {
		t.Fatalf("clear verification: %d, %v", remaining, err)
	}
}
