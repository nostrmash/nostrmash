package store_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestLifecycleExactKind1ExpiryActor(t *testing.T) {
	ownerURL := os.Getenv("TEST_EXPIRY_ACTOR_DATABASE_URL")
	expiryURL := os.Getenv("TEST_EXPIRY_ACTOR_LOGIN_URL")
	if ownerURL == "" || expiryURL == "" {
		t.Skip("requires an isolated public-schema database with the separately installed expiry actor")
	}
	ctx := t.Context()
	owner, err := pgxpool.New(ctx, ownerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(owner.Close)
	actor, err := pgxpool.New(ctx, expiryURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(actor.Close)
	var digest string
	if err := owner.QueryRow(ctx, `SELECT active_digest FROM lifecycle_policy_state WHERE active_generation=1`).Scan(&digest); err != nil {
		t.Fatal(err)
	}
	var restricted bool
	if err := actor.QueryRow(ctx, `SELECT current_user='nostrmash_lifecycle_expirer' AND current_setting('temp_file_limit')='0'
		AND NOT has_table_privilege(current_user,'public.events','DELETE')
		AND NOT has_table_privilege(current_user,'lifecycle_expiry.kind1_tickets','INSERT,UPDATE,DELETE')`).Scan(&restricted); err != nil || !restricted {
		t.Fatalf("expiry actor has an unexpected privilege or connection setting: %t %v", restricted, err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	old := now.AddDate(0, 0, -100)
	if _, err := owner.Exec(ctx, `INSERT INTO historical_effect_scope
		(epoch, first_day,filter_version,derivation_version,closed_through,authority_from)
		VALUES ('expiry-fixture',current_date,'fixture',1,current_date-1,current_date)`); err != nil {
		t.Fatal(err)
	}
	seed := func(label string, firstSeen time.Time) string {
		t.Helper()
		id, raw := lifecycleSigned(t, 1, old, label)
		tx, err := owner.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx) //nolint:errcheck // Already committed or discarded with the fixture.
		if _, err := tx.Exec(ctx, `SELECT lifecycle_claim_canonical_write()`); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO events(id,pubkey,created_at,first_seen_at,kind,sig,content,raw_json)
			SELECT $1,v->>'pubkey',$2,$3,1,v->>'sig',v->>'content',v FROM (SELECT $4::jsonb v) s`, id, old.Unix(), firstSeen, raw); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		return id
	}
	eligible := seed("ordinary aged signed source", old)
	protected := seed("a reserved signed source", old)
	late := seed("an old but recently first observed source", now.Add(-time.Hour))
	stage := func(source string, receipts []int64, frontier int64) string {
		t.Helper()
		var ticket string
		if err := owner.QueryRow(ctx, `INSERT INTO lifecycle_expiry.kind1_tickets
		    (id,generation,digest,as_of,expires_at,expected_frontier,signed_backup_sha256,payload_sha256_by_id,
		     evidence_receipts,max_payload_bytes,max_wal_bytes)
		    SELECT gen_random_uuid(),1,$2,$3,clock_timestamp()+interval '60 seconds',$4,$5,
		        jsonb_build_object(e.id,encode(sha256(convert_to(e.raw_json::text,'UTF8')),'hex')),$6,1048576,536870912
		    FROM events e WHERE e.id=$1 RETURNING id::text`, source, digest, now, frontier, strings.Repeat("a", 64), receipts).Scan(&ticket); err != nil {
			t.Fatal(err)
		}
		return ticket
	}
	call := func(ticket string) (int64, int64, error) {
		t.Helper()
		var deleted, frontier int64
		err := actor.QueryRow(ctx, `SELECT deleted,frontier FROM lifecycle_expiry.apply_kind1_ticket($1::uuid)`, ticket).Scan(&deleted, &frontier)
		return deleted, frontier, err
	}
	if _, _, err := call(stage(eligible, []int64{1, 2, 3, 4}, 0)); err == nil || !strings.Contains(err.Error(), "authenticated evidence") {
		t.Fatalf("expiry did not require authenticated inventories: %v", err)
	}
	var receipts []int64
	for _, producer := range []string{"creator", "enforcement", "financial", "user_references"} {
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := owner.Exec(ctx, "INSERT INTO lifecycle_evidence_owners(owner, public_key, pin_limit) VALUES ($1,$2,8)", producer, []byte(public)); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(nil)
		inventory := store.LifecycleEvidenceAttestation{Owner: producer, Generation: 1, PolicyDigest: digest,
			Revision: 1, Cutoff: now.Unix(), ValidUntil: now.Add(time.Hour).Unix(), PinDigest: hex.EncodeToString(sum[:])}
		message, err := inventory.SigningPayload()
		if err != nil {
			t.Fatal(err)
		}
		receipt, err := store.ImportLifecycleEvidence(ctx, owner, store.LifecycleEvidenceImport{
			Attestation: inventory, EventIDs: []string{}, Signature: ed25519.Sign(private, message),
		})
		if err != nil {
			t.Fatal(err)
		}
		receipts = append(receipts, receipt)
	}
	protectedTicket := stage(protected, receipts, 0)
	if _, err := store.ReserveLifecycleReference(ctx, owner, "creator", strings.Repeat("c", 64), protected); err != nil {
		t.Fatal(err)
	}
	for _, ticket := range []string{protectedTicket, stage(late, receipts, 0)} {
		if _, _, err := call(ticket); err == nil || !strings.Contains(err.Error(), "protection") {
			t.Fatalf("a new reference or late first observation did not refuse expiry: %v", err)
		}
	}
	validTicket := stage(eligible, receipts, 0)
	deleted, frontier, err := call(validTicket)
	if err != nil || deleted != 1 || frontier != now.AddDate(0, 0, -90).Unix() {
		t.Fatalf("exact expiry settlement: deleted=%d frontier=%d err=%v", deleted, frontier, err)
	}
	if _, _, err := call(validTicket); err == nil {
		t.Fatal("the same grant could be reused")
	}
	var survivors, expired int
	if err := owner.QueryRow(ctx, "SELECT count(*) FILTER(WHERE id IN ($1,$2)),count(*) FILTER(WHERE id=$3) FROM events",
		protected, late, eligible).Scan(&survivors, &expired); err != nil || survivors != 2 || expired != 0 {
		t.Fatalf("unexpected exact-page state: survivors=%d expired=%d err=%v", survivors, expired, err)
	}
}
