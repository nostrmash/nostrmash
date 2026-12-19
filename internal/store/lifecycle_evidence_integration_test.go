package store_test

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

func TestSignedLifecycleEvidenceCoversIndexedReadOnlyAudit(t *testing.T) {
	ctx := t.Context()
	pool := lifecycleFixture(t)
	policy := lifecycleFixturePolicy(t, 1, "balanced", "")
	authority, err := store.ProposeLifecyclePolicy(ctx, pool, policy, store.LifecycleProposalRef{})
	if err != nil {
		t.Fatal(err)
	}
	trial, err := store.NewPostgresStore(pool).InstallProposedLifecycleRehearsal(ctx, nil, authority.Proposed.LifecycleProposalRef)
	if err != nil {
		t.Fatal(err)
	}
	operators := []string{"creator", "enforcement", "financial", "user_references"}
	keys := make(map[string]ed25519.PrivateKey)
	for _, owner := range operators {
		seed := sha256.Sum256([]byte("disposable custody " + owner))
		key := ed25519.NewKeyFromSeed(seed[:])
		keys[owner] = key
		if _, err := pool.Exec(ctx, `INSERT INTO lifecycle_evidence_owners (owner,public_key,pin_limit) VALUES ($1,$2,4096)`,
			owner, []byte(key.Public().(ed25519.PublicKey))); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC().Truncate(time.Second)
	created := now.AddDate(0, 0, -100)
	note, raw := lifecycleSigned(t, 1, created, "custodied old note")
	if _, err := pool.Exec(ctx, `INSERT INTO events(id,pubkey,created_at,first_seen_at,kind,sig,content,raw_json)
		SELECT $1,v->>'pubkey',$2,$3,1,v->>'sig',v->>'content',v FROM (SELECT $4::jsonb v) s`, note, created.Unix(), created, raw); err != nil {
		t.Fatal(err)
	}
	ids := []string{note}
	for i := 1; i <= 1536; i++ {
		ids = append(ids, fmt.Sprintf("%064x", i))
	}
	slices.Sort(ids)
	inventory := func(owner string, docs []string, revision int64, cutoff time.Time, keyEpoch ...int64) store.LifecycleEvidenceImport {
		t.Helper()
		if docs == nil {
			docs = []string{}
		}
		digest := sha256.New()
		for _, id := range docs {
			key, err := hex.DecodeString(id)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = digest.Write(key)
		}
		attestation := store.LifecycleEvidenceAttestation{Owner: owner, Generation: policy.Generation,
			PolicyDigest: policy.Digest, Revision: revision, Cutoff: cutoff.Unix(), ValidUntil: now.Add(time.Hour).Unix(),
			PinCount: len(docs), PinDigest: hex.EncodeToString(digest.Sum(nil))}
		if len(keyEpoch) != 0 {
			attestation.KeyEpoch = keyEpoch[0]
		}
		payload, err := attestation.SigningPayload()
		if err != nil {
			t.Fatal(err)
		}
		return store.LifecycleEvidenceImport{Attestation: attestation, EventIDs: docs, Signature: ed25519.Sign(keys[owner], payload)}
	}
	reader := retention.New(pool)
	req := retention.LifecyclePreviewRequest{Generation: policy.Generation, AsOf: now, Days: 90, Limit: 16,
		EvidenceDigest: policy.Digest}
	if _, err := reader.PreviewLifecycle(ctx, req); err == nil {
		t.Fatal("an absent custodian did not block the protected view")
	}
	if _, err := trial.ExpireKind1(ctx, now, 16); err == nil {
		t.Fatal("an absent custodian did not block expiry")
	}
	first := inventory("creator", ids, 1, now)
	incomplete := first
	incomplete.EventIDs = ids[:1024]
	if _, err := store.ImportLifecycleEvidence(ctx, pool, incomplete); err == nil {
		t.Fatal("partial manifest acquired a receipt")
	}
	forged := first
	forged.Signature = make([]byte, ed25519.SignatureSize)
	if _, err := store.ImportLifecycleEvidence(ctx, pool, forged); err == nil {
		t.Fatal("unsigned inventory acquired a receipt")
	}
	receipt, err := store.ImportLifecycleEvidence(ctx, pool, first)
	if err != nil || receipt == 0 {
		t.Fatalf("larger indexed inventory receipt: %d %v", receipt, err)
	}
	if retry, err := store.ImportLifecycleEvidence(ctx, pool, first); err != nil || retry != receipt {
		t.Fatalf("exact retry was not idempotent: %d %v", retry, err)
	}
	for _, owner := range operators[1:] {
		if _, err := store.ImportLifecycleEvidence(ctx, pool, inventory(owner, nil, 1, now)); err != nil {
			t.Fatal(err)
		}
	}
	report, err := reader.PreviewLifecycle(ctx, req)
	if err != nil || report.Scanned != 1 || report.Protected["explicit"] != 1 || report.LocalMarkerFree != 0 || report.Coverage != "partial" {
		t.Fatalf("signed evidence indexed audit: %+v %v", report, err)
	}
	if _, err := store.ImportLifecycleEvidence(ctx, pool, inventory("creator", nil, 2, created)); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.PreviewLifecycle(ctx, req); err == nil {
		t.Fatal("audit fell back to an older generation after a narrower attestation")
	}
	// The former append-only pool would consume more than 120,000 pins.
	for revision := int64(3); revision <= 82; revision++ {
		if _, err := store.ImportLifecycleEvidence(ctx, pool, inventory("creator", ids, revision, now)); err != nil {
			t.Fatalf("renewal %d: %v", revision, err)
		}
	}
	assertLifecycleCount(t, pool, len(ids), "SELECT count(*) FROM lifecycle_evidence_current_pins")
	assertLifecycleCount(t, pool, 16, "SELECT count(*) FROM lifecycle_evidence_receipts WHERE owner='creator'")
	if _, err := store.ImportLifecycleEvidence(ctx, pool, first); err == nil {
		t.Fatal("compacted audit history allowed an old revision")
	}
	original := keys["creator"]
	oldProof := inventory("creator", ids, 82, now)
	seed := sha256.Sum256([]byte("replacement creator key"))
	next := ed25519.NewKeyFromSeed(seed[:])
	rotate := func(previous, replacement ed25519.PrivateKey) error {
		return store.RotateLifecycleEvidenceKey(ctx, pool, "creator", previous.Public().(ed25519.PublicKey), replacement.Public().(ed25519.PublicKey))
	}
	if err := rotate(original, next); err != nil {
		t.Fatal(err)
	}
	if err := rotate(original, next); err == nil {
		t.Fatal("a stale rotation changed the registration")
	}
	if _, err := reader.PreviewLifecycle(ctx, req); err == nil {
		t.Fatal("audit accepted evidence from the rotated key")
	}
	if err := rotate(next, original); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ImportLifecycleEvidence(ctx, pool, oldProof); err == nil {
		t.Fatal("restoring an old key reopened a previous key epoch")
	}
	if _, err := reader.PreviewLifecycle(ctx, req); err == nil {
		t.Fatal("restoring an old key revived prior custody")
	}
	if _, err := store.ImportLifecycleEvidence(ctx, pool, inventory("creator", ids, 83, now, 3)); err != nil {
		t.Fatal(err)
	}
	report, err = reader.PreviewLifecycle(ctx, req)
	if err != nil || report.Protected["explicit"] != 1 {
		t.Fatalf("replacement custody did not cover the protected event: %+v %v", report, err)
	}
	unreferenced, unreferencedRaw := lifecycleSigned(t, 1, created, "eligible old note")
	if _, err := pool.Exec(ctx, `INSERT INTO events(id,pubkey,created_at,first_seen_at,kind,sig,content,raw_json)
		SELECT $1,v->>'pubkey',$2,$3,1,v->>'sig',v->>'content',v FROM (SELECT $4::jsonb v) s`,
		unreferenced, created.Unix(), created, unreferencedRaw); err != nil {
		t.Fatal(err)
	}
	page, err := trial.ExpireKind1(ctx, now.Add(-time.Second), 16)
	if err != nil || page.Expired != 1 || page.ProtectedByReason["explicit"] != 1 {
		t.Fatalf("expiry did not enforce signed custody: %+v %v", page, err)
	}
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", unreferenced)

	var retained int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM events WHERE id=$1", note).Scan(&retained); err != nil || retained != 1 {
		t.Fatalf("auditing altered canonical custody: %d %v", retained, err)
	}
	activeID, activeRaw := lifecycleSigned(t, 1, created, "eligible under serving authority")
	if _, err := pool.Exec(ctx, `INSERT INTO events(id,pubkey,created_at,first_seen_at,kind,sig,content,raw_json)
		SELECT $1,v->>'pubkey',$2,$3,1,v->>'sig',v->>'content',v FROM (SELECT $4::jsonb v) s`,
		activeID, created.Unix(), created, activeRaw); err != nil {
		t.Fatal(err)
	}
	if _, err := trial.ExpireActiveKind1Trial(ctx, now, 16); err == nil {
		t.Fatal("inactive proposal moved the serving frontier")
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only;
		ALTER TABLE events ENABLE TRIGGER lifecycle_write_barrier;`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE lifecycle_policy_state SET active_generation=$1,active_digest=$2 WHERE singleton`,
		policy.Generation, policy.Digest); err != nil {
		t.Fatal(err)
	}
	serving, err := store.ReadLifecycleAuthority(ctx, pool)
	if err != nil || serving.ActiveDigest != policy.Digest || serving.AppliedPolicy != "balanced" {
		t.Fatalf("operator did not verify active authority: %+v %v", serving, err)
	}
	if _, err := store.ImportLifecycleEvidence(ctx, pool, inventory("creator", ids, 84, now, 3)); err != nil {
		t.Fatalf("active producer could not renew its signed inventory: %v", err)
	}
	page, err = trial.ExpireActiveKind1Trial(ctx, now, 16)
	frontier := now.AddDate(0, 0, -90).Unix()
	if err != nil || page.Expired != 1 || page.ProtectedByReason["explicit"] != 1 || page.ClosedBefore != frontier {
		t.Fatalf("active expiry did not atomically apply the signed custody page: %+v %v", page, err)
	}
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", activeID)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM events WHERE id=$1", note)
	assertLifecycleCount(t, pool, 1, "SELECT count(*) FROM lifecycle_policy_state WHERE canonical_closed_before=$1", frontier)
	parsed := nostr.ParseAndValidate(activeRaw, nostr.Options{})
	if !parsed.Valid() {
		t.Fatal(parsed.Err)
	}
	e := parsed.Event
	signed := model.Event{ID: e.ID, Pubkey: e.Pubkey, Kind: e.Kind, CreatedAt: e.CreatedAt, Content: e.Content, Sig: e.Sig, RawJSON: activeRaw}
	postgres := store.NewPostgresStore(pool)
	assertHeld := func() {
		t.Helper()
		writer, err := postgres.OpenLiveLifecycle(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writer.InsertCanonicalEventWithResult(ctx, signed, e.Tags, "wss://relay.example.com", now); !errors.Is(err, readmodel.ErrEventWithheld) {
			t.Fatalf("expired source re-entered live storage: %v", err)
		}
		if _, err := postgres.StorePublishedEvent(ctx, signed, e.Tags, "wss://relay.example.com", now); !errors.Is(err, store.ErrLifecyclePublicationOutOfScope) {
			t.Fatalf("expired source re-entered through publication: %v", err)
		}
	}
	assertHeld()
	if _, err := pool.Exec(ctx, `UPDATE lifecycle_policy_state SET active_generation=0,active_digest=NULL WHERE singleton`); err != nil {
		t.Fatal(err)
	}
	assertHeld()
	assertLifecycleCount(t, pool, 0, "SELECT count(*) FROM events WHERE id=$1", activeID)
}
