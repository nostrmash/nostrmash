package store_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

func TestLifecycleExactKind1ExpiryActor(t *testing.T) {
	ownerURL := os.Getenv("TEST_EXPIRY_ACTOR_DATABASE_URL")
	expiryURL := os.Getenv("TEST_EXPIRY_ACTOR_LOGIN_URL")
	servingURL := os.Getenv("TEST_EXPIRY_SERVING_LOGIN_URL")
	producerURL := os.Getenv("TEST_EXPIRY_PRODUCER_LOGIN_URL")
	auditURL := os.Getenv("TEST_EXPIRY_AUDIT_LOGIN_URL")
	if ownerURL == "" || expiryURL == "" || servingURL == "" || producerURL == "" || auditURL == "" {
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
	serving, err := pgxpool.New(ctx, servingURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(serving.Close)
	producerPool, err := pgxpool.New(ctx, producerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producerPool.Close)
	auditor, err := pgxpool.New(ctx, auditURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(auditor.Close)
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
	now := time.Now().UTC().Truncate(time.Second).Add(-500 * time.Millisecond)
	old := now.AddDate(0, 0, -100)
	cutoff := now.AddDate(0, 0, -90)
	if _, err := owner.Exec(ctx, `INSERT INTO historical_effect_scope
		(epoch, first_day,filter_version,derivation_version,closed_through,authority_from)
		VALUES ('expiry-fixture',current_date,'fixture',1,current_date-1,current_date)`); err != nil {
		t.Fatal(err)
	}
	materialize := func(id string, raw []byte, firstSeen time.Time) {
		t.Helper()
		tx, err := owner.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx) //nolint:errcheck // Already committed or discarded with the fixture.
		if _, err := tx.Exec(ctx, `SELECT lifecycle_claim_canonical_write()`); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO events(id,pubkey,created_at,first_seen_at,kind,sig,content,raw_json)
			SELECT $1,v->>'pubkey',(v->>'created_at')::bigint,$2,1,v->>'sig',v->>'content',v FROM (SELECT $3::jsonb v) s`, id, firstSeen, raw); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	seed := func(label string, firstSeen time.Time) (string, []byte) {
		t.Helper()
		id, raw := lifecycleSigned(t, 1, old, label)
		materialize(id, raw, firstSeen)
		return id, raw
	}
	// This authored second is strictly old at a fractional cutoff. Its
	// first observation is independently old and the resulting frontier
	// must prevent the exact signed bytes from ordinary re-entry.
	eligible, eligibleRaw := lifecycleSigned(t, 1, cutoff, "ordinary aged signed source")
	materialize(eligible, eligibleRaw, old)
	protected, _ := seed("a reserved signed source", old)
	late, _ := seed("an old but recently first observed source", now.Add(-time.Hour))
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
		var refusal *string
		err := actor.QueryRow(ctx, `SELECT deleted,frontier,refusal FROM lifecycle_expiry.apply_kind1_ticket($1::uuid)`, ticket).
			Scan(&deleted, &frontier, &refusal)
		if err == nil && refusal != nil {
			err = errors.New(*refusal)
		}
		return deleted, frontier, err
	}
	if _, _, err := call(stage(eligible, []int64{1, 2, 3, 4}, 0)); err == nil || !strings.Contains(err.Error(), "authenticated evidence") {
		t.Fatalf("expiry did not require authenticated inventories: %v", err)
	}
	previewRequest := retention.LifecyclePreviewRequest{Generation: 1, EvidenceDigest: digest,
		AsOf: now, Days: 90, Limit: 16, ActiveEvidence: true}
	if _, err := retention.New(auditor).PreviewKind1ExpiryPage(ctx, previewRequest); err == nil || !strings.Contains(err.Error(), "signed custody") {
		t.Fatal("an absent producer inventory allowed exact candidate export")
	}
	var receipts []int64
	for _, producer := range []string{"creator", "enforcement", "financial", "user_references"} {
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := owner.Exec(ctx, `INSERT INTO lifecycle_evidence_owners(owner,public_key,pin_limit) VALUES ($1,$2,8)
			ON CONFLICT (owner) DO UPDATE SET public_key=excluded.public_key`, producer, []byte(public)); err != nil {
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
	reserve := func(source, label string) (int64, error) {
		var receipt int64
		key := sha256.Sum256([]byte(label))
		err := producerPool.QueryRow(ctx, `SELECT lifecycle_expiry.reserve_producer_reference(1,$1,$2,$3)`, digest, key[:], source).Scan(&receipt)
		return receipt, err
	}
	if _, err := reserve(protected, "a committed source reference"); err != nil {
		t.Fatal(err)
	}
	finite, err := reserve(eligible, "a reference rolled back in its producer")
	if err != nil {
		t.Fatal(err)
	}
	if duplicate, err := reserve(eligible, "a reference rolled back in its producer"); err != nil || duplicate != finite {
		t.Fatalf("producer retry reservation changed: %d %v", duplicate, err)
	}
	if _, err := producerPool.Exec(ctx, `SELECT * FROM lifecycle_expiry.producer_reference_page(0,129)`); err == nil {
		t.Fatal("an unbounded producer reconciliation page was accepted")
	}
	var reconciledID string
	if err := producerPool.QueryRow(ctx, `SELECT event_id FROM lifecycle_expiry.producer_reference_page($1::bigint-1,1)`, finite).
		Scan(&reconciledID); err != nil || reconciledID != eligible {
		t.Fatalf("an interrupted producer could not find its exact durable receipt: %q %v", reconciledID, err)
	}
	key := sha256.Sum256([]byte("a reference rolled back in its producer"))
	var released bool
	if err := producerPool.QueryRow(ctx, `SELECT lifecycle_expiry.release_producer_reference(1,$1,$2,$3)`, digest, finite, key[:]).Scan(&released); err != nil || !released {
		t.Fatalf("producer reservation could not release: %t %v", released, err)
	}
	unobserved, unobservedRaw := lifecycleSigned(t, 1, old, "an independently referenced signed source")
	unobservedLabel := "a producer reference predating canonical acquisition"
	unobservedReceipt, err := reserve(unobserved, unobservedLabel)
	if err != nil {
		t.Fatalf("trusted intake coverage incorrectly blocked a producer reference: %v", err)
	}
	if err := producerPool.QueryRow(ctx, `SELECT event_id FROM lifecycle_expiry.producer_reference_page($1::bigint-1,1)`, unobservedReceipt).
		Scan(&reconciledID); err != nil || reconciledID != unobserved {
		t.Fatalf("the producer could not reconcile its pre-acquisition receipt: %q %v", reconciledID, err)
	}
	materialize(unobserved, unobservedRaw, old)
	if duplicate, err := reserve(unobserved, unobservedLabel); err != nil || duplicate != unobservedReceipt {
		t.Fatalf("canonical acquisition changed the producer receipt: %d %v", duplicate, err)
	}
	if _, err := producerPool.Exec(ctx, `SELECT lifecycle_expiry.apply_kind1_ticket($1::uuid)`, protectedTicket); err == nil {
		t.Fatal("the producer could exercise expiry authority")
	}
	servingCtx := lifecycle.WithServingGeneration(ctx, lifecycle.Effective{Generation: 1, Digest: digest, Preset: lifecycle.Balanced})
	defaultStore := store.NewPostgresStore(serving)
	intake, err := defaultStore.OpenLiveLifecycle(servingCtx)
	if err != nil {
		t.Fatal(err)
	}
	parse := func(raw []byte) (model.Event, [][]string) {
		t.Helper()
		parsed := nostr.ParseAndValidate(raw, nostr.Options{})
		if !parsed.Valid() {
			t.Fatalf("fixture source signature did not validate: %v", parsed.Err)
		}
		event := parsed.Event
		return model.Event{ID: event.ID, Pubkey: event.Pubkey, Kind: event.Kind, CreatedAt: event.CreatedAt,
			Sig: event.Sig, Content: event.Content, RawJSON: parsed.RawJSON}, event.Tags
	}
	report, reportRaw := lifecycleSigned(t, 1984, now, "a scoped report", []string{"e", late, "spam"})
	reportEvent, reportTags := parse(reportRaw)
	if inserted, err := intake.InsertCanonicalEventWithResult(servingCtx, reportEvent, reportTags, "wss://relay.example.com", now); err != nil || !inserted.EventInserted {
		t.Fatalf("could not ingest the signed production report: %+v %v", inserted, err)
	}
	if err := derivation.EnsureRegisteredDerivations(ctx, owner); err != nil {
		t.Fatal(err)
	}
	worker := derivation.NewHandlers(serving)
	if err := worker.EnableDurableReportCustody(servingCtx); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Exec(ctx, `ALTER TABLE report_targets ADD CHECK (false)`); err != nil {
		t.Fatal(err)
	}
	if err := worker.ProjectReportTargets(servingCtx, report); err == nil {
		t.Fatal("a broken report projection unexpectedly completed")
	}
	assertLifecycleCount(t, owner, 0, "SELECT count(*) FROM lifecycle_reference_reservations WHERE event_id=$1", report)
	if _, err := owner.Exec(ctx, `ALTER TABLE report_targets DROP CONSTRAINT report_targets_check`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := worker.ProjectReportTargets(servingCtx, report); err != nil {
			t.Fatal(err)
		}
	}
	assertLifecycleCount(t, owner, 1, "SELECT count(*) FROM lifecycle_reference_reservations WHERE event_id=$1 AND owner='enforcement'", report)
	assertLifecycleCount(t, owner, 1, "SELECT count(*) FROM report_targets WHERE report_event_id=$1 AND target_value=$2", report, late)
	for _, ticket := range []string{protectedTicket, stage(late, receipts, 0), stage(unobserved, receipts, 0)} {
		if _, _, err := call(ticket); err == nil || !strings.Contains(err.Error(), "protection") {
			t.Fatalf("a new reference or late first observation did not refuse expiry: %v", err)
		}
		assertLifecycleCount(t, owner, 1, `SELECT count(*) FROM lifecycle_expiry.kind1_tickets
			WHERE id=$1::uuid AND consumed_at IS NOT NULL AND deleted=0 AND failure_state IS NOT NULL`, ticket)
		if _, _, err := call(ticket); err == nil {
			t.Fatal("an aborted deletion retained a spendable grant")
		}
	}
	preview, err := retention.New(auditor).PreviewKind1ExpiryPage(ctx, previewRequest)
	if err != nil || len(preview.PayloadByID) != 1 || len(preview.PayloadByID[eligible]) != 64 || len(preview.EvidenceReceipts) != 4 {
		t.Fatalf("exact read-only review selected unexpected sources: %+v %v", preview, err)
	}
	single := previewRequest
	single.Limit = 1
	var scanned, selected int
	for range 6 {
		page, err := retention.New(auditor).PreviewKind1ExpiryPage(ctx, single)
		if err != nil {
			t.Fatal(err)
		}
		scanned += page.Scanned
		selected += len(page.PayloadByID)
		if !page.PageFull {
			break
		}
		if page.Next == single.After {
			t.Fatal("an independently protected row blocked the rolling selector cursor")
		}
		single.After = page.Next
	}
	if scanned != 3 || selected != 1 {
		t.Fatalf("bounded continuation changed the candidate cohort: scanned=%d selected=%d", scanned, selected)
	}
	var exactSize int64
	if err := owner.QueryRow(ctx, `SELECT octet_length(convert_to(raw_json::text,'UTF8')) FROM events WHERE id=$1`, eligible).Scan(&exactSize); err != nil || exactSize != preview.PayloadBytes {
		t.Fatalf("payload size mismatch: %d %d %v", exactSize, preview.PayloadBytes, err)
	}
	for _, limits := range [][2]int64{{1048577, 536870912}, {1048576, 536870913}, {exactSize - 1, 536870912}} {
		over := stage(eligible, receipts, 0)
		if _, err := owner.Exec(ctx, `UPDATE lifecycle_expiry.kind1_tickets SET max_payload_bytes=$1,max_wal_bytes=$2 WHERE id=$3::uuid`, limits[0], limits[1], over); err != nil {
			t.Fatal(err)
		}
		if n, _, err := call(over); err == nil || n != 0 {
			t.Fatal("over-budget ticket spent a signed source")
		}
	}
	validTicket := stage(eligible, receipts, 0)
	var deleted, frontier int64
	if os.Getenv("TEST_EXPIRY_VERIFIER") != "" {
		// The actor is limited to one connection. Hand that position to
		// the scheduler and reopen it only for the subsequent replay check.
		actor.Close()
		serialized, encodeErr := json.Marshal(preview)
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		cmd := exec.CommandContext(ctx, "python3", "-B", "../../scripts/ops/fixture-expiry-scheduler.py", validTicket)
		cmd.Stdin = bytes.NewReader(serialized)
		cmd.Stderr = os.Stderr
		result, runErr := cmd.Output()
		if runErr != nil {
			t.Fatal(runErr)
		}
		var settled struct {
			Deleted  int64
			Frontier int64
		}
		if err = json.Unmarshal(result, &settled); err != nil {
			t.Fatal(err)
		}
		deleted, frontier = settled.Deleted, settled.Frontier
		actor, err = pgxpool.New(ctx, expiryURL)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(actor.Close)
	} else {
		deleted, frontier, err = call(validTicket)
	}
	if err != nil || deleted != 1 || frontier != cutoff.Unix()+1 {
		t.Fatalf("exact expiry settlement: deleted=%d frontier=%d err=%v", deleted, frontier, err)
	}
	if _, _, err := call(validTicket); err == nil {
		t.Fatal("the same grant could be reused")
	}
	archived, tags := parse(eligibleRaw)
	if outcome, err := defaultStore.InsertGuardedNote(servingCtx, archived, tags, "wss://relay.example.com", now); !errors.Is(err, readmodel.ErrLookupReadThrough) || outcome.EventInserted {
		t.Fatalf("the exact signed archive could not read through its closed frontier: %+v %v", outcome, err)
	}
	if outcome, err := intake.InsertCanonicalEventWithResult(servingCtx, archived, tags, "wss://relay.example.com", now); !errors.Is(err, readmodel.ErrEventWithheld) || outcome.EventInserted {
		t.Fatalf("ordinary re-entry recreated deleted canonical data: %+v %v", outcome, err)
	}
	key = sha256.Sum256([]byte(unobservedLabel))
	if err := producerPool.QueryRow(ctx, `SELECT lifecycle_expiry.release_producer_reference(1,$1,$2,$3)`, digest, unobservedReceipt, key[:]).Scan(&released); err != nil || !released {
		t.Fatalf("pre-acquisition receipt could not release after observation: %t %v", released, err)
	}
	assertLifecycleCount(t, owner, 0, "SELECT count(*) FROM lifecycle_expiry.unobserved_references WHERE event_id=$1", unobserved)
	var survivors, expired int
	if err := owner.QueryRow(ctx, "SELECT count(*) FILTER(WHERE id IN ($1,$2)),count(*) FILTER(WHERE id=$3) FROM events",
		protected, late, eligible).Scan(&survivors, &expired); err != nil || survivors != 2 || expired != 0 {
		t.Fatalf("unexpected exact-page state: survivors=%d expired=%d err=%v", survivors, expired, err)
	}
}
