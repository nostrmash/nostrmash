package read

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func mutualFixtureKey(i int) string { return fmt.Sprintf("%064x", i) }

func setMutualFixtureList(t *testing.T, pool *pgxpool.Pool, author int, targets []string) string {
	t.Helper()
	id := mutualFixtureKey(500000 + author)
	key := mutualFixtureKey(author)
	tags := make([][]string, len(targets))
	for i, target := range targets {
		tags[i] = []string{"p", target}
	}
	raw, err := json.Marshal(map[string]any{"tags": tags})
	if err != nil {
		t.Fatal(err)
	}
	if targets == nil {
		targets = []string{}
	}
	contacts, err := json.Marshal(targets)
	if err != nil {
		t.Fatal(err)
	}
	statements := []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json) VALUES($1,$2,3,200,'fixture','',$3)`, []any{id, key, raw}},
		{`UPDATE replaceable_state SET event_id=$1,created_at=200 WHERE pubkey=$2 AND kind=3`, []any{id, key}},
		{`UPDATE contact_lists_latest SET event_id=$1,created_at=200,contacts_json=$3 WHERE pubkey=$2`, []any{id, key, contacts}},
		{`DELETE FROM follower_edges WHERE follower_pubkey=$1`, []any{key}},
		{`INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		  SELECT DISTINCT target,$1,$2,200,1 FROM unnest($3::text[]) target WHERE target <> $1 AND target ~ '^[0-9a-f]{64}$'`, []any{key, id, targets}},
	}
	for i, stmt := range statements {
		if _, err := pool.Exec(t.Context(), stmt.sql, stmt.args...); err != nil {
			t.Fatalf("mutual fixture statement %d: %v", i, err)
		}
	}
	return id
}

func TestMutualCandidatePaginationAndRevalidation(t *testing.T) {
	pool := relationshipWitnessFixture(t, 55)
	store := New(pool)
	ctx := t.Context()
	owner := mutualFixtureKey(1)
	req := readmodel.MutualCandidateRequest{OwnerPubkey: owner}
	over, err := store.ReadMutualCandidatePage(ctx, req)
	if err != nil || over.IncompleteReason != "candidate_limit" || over.Exhausted || len(over.Candidates) != 0 {
		t.Fatalf("oversized roster: %+v, %v", over, err)
	}
	targets := []string{owner, "invalid", mutualFixtureKey(2)}
	for i := 2; i <= 53; i++ {
		targets = append(targets, mutualFixtureKey(i))
	}
	ownerEvent := setMutualFixtureList(t, pool, 1, targets)
	presentEvent := setMutualFixtureList(t, pool, 2, []string{owner})
	first, err := store.ReadMutualCandidatePage(ctx, req)
	if err != nil || first.OwnerEventID != ownerEvent || len(first.Candidates) != 50 || first.Exhausted ||
		first.NextAfter != mutualFixtureKey(51) || first.IncompleteReason != "" || first.Candidates[0].Status != "present" ||
		first.Candidates[0].SourceEventID == nil || *first.Candidates[0].SourceEventID != presentEvent {
		t.Fatalf("first page: %+v, %v", first, err)
	}
	req.OwnerEventID, req.After = ownerEvent, first.NextAfter
	identified, err := store.ReadMutualCandidatePage(ctx, req)
	if err != nil || !identified.Exhausted || identified.NextAfter != "" || identified.IncompleteReason != "" || len(identified.Candidates) != 2 {
		t.Fatalf("last page: %+v, %v", identified, err)
	}
	witnesses := make([]readmodel.FollowWitness, 0, 52)
	for _, evidence := range append(first.Candidates, identified.Candidates...) {
		if evidence.SourceEventID == nil || (evidence.Status != "present" && evidence.Status != "absent") {
			t.Fatalf("incomplete witness %+v", evidence)
		}
		witnesses = append(witnesses, readmodel.FollowWitness{FollowPair: evidence.FollowPair, SourceEventID: *evidence.SourceEventID, Status: evidence.Status})
	}
	validate := func(input []readmodel.FollowWitness) readmodel.FollowWitnessValidation {
		t.Helper()
		result, err := store.RevalidateMutualFollowWitnesses(ctx, owner, ownerEvent, input)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	if result := validate(witnesses[:50]); result.IncompleteReason != "candidate_set_changed" || result.Checked != 0 {
		t.Fatalf("truncated roster revalidation: %+v", result)
	}
	if result := validate(witnesses); result.IncompleteReason != "" || result.Checked != 52 || len(result.Mismatches) != 0 || result.AsOf.IsZero() {
		t.Fatalf("complete roster revalidation: %+v", result)
	}
	pendingAuthor := mutualFixtureKey(53)
	if _, err := pool.Exec(ctx, `INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json)
	    VALUES($1,$2,3,300,'fixture','','{"tags":[]}')`, mutualFixtureKey(930000), pendingAuthor); err != nil {
		t.Fatal(err)
	}
	if result := validate(witnesses); len(result.Mismatches) != 1 || result.Mismatches[0].Index != 51 || result.Mismatches[0].Reason != "source_changed" {
		t.Fatalf("one changed reciprocal winner: %+v", result)
	}
	pending, err := store.ReadMutualCandidatePage(ctx, req)
	if err != nil || !pending.Exhausted || pending.Candidates[1].Status != "unknown" || pending.Candidates[1].Reason != "accepted_winner_ahead" {
		t.Fatalf("exhaustion cannot resolve this candidate: %+v, %v", pending, err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM follower_edges WHERE follower_pubkey=$1 AND followed_pubkey=$2", owner, mutualFixtureKey(3)); err != nil {
		t.Fatal(err)
	}
	if result := validate(witnesses); result.IncompleteReason != "projection_inconsistent" || result.Checked != 0 {
		t.Fatalf("lost owner edge: %+v", result)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json)
	    VALUES($1,$2,3,300,'fixture','','{"tags":[]}')`, mutualFixtureKey(930001), owner); err != nil {
		t.Fatal(err)
	}
	changed, err := store.ReadMutualCandidatePage(ctx, req)
	if err != nil || changed.IncompleteReason != "owner_changed" || changed.Exhausted || len(changed.Candidates) != 0 {
		t.Fatalf("cannot continue after owner changed: %+v, %v", changed, err)
	}
}

func TestEmptyMutualCandidateRoster(t *testing.T) {
	pool := relationshipWitnessFixture(t, 3)
	store := New(pool)
	owner := mutualFixtureKey(2)
	event := setMutualFixtureList(t, pool, 2, nil)
	page, err := store.ReadMutualCandidatePage(t.Context(), readmodel.MutualCandidateRequest{OwnerPubkey: owner})
	if err != nil || !page.Exhausted || page.IncompleteReason != "" || page.OwnerEventID != event || len(page.Candidates) != 0 {
		t.Fatalf("known empty page: %+v %v", page, err)
	}
	decision, err := store.RevalidateMutualFollowWitnesses(t.Context(), owner, event, nil)
	if err != nil || decision.IncompleteReason != "" || decision.Checked != 0 || decision.AsOf.IsZero() {
		t.Fatalf("known empty decision: %+v %v", decision, err)
	}
	missing, err := store.ReadMutualCandidatePage(t.Context(), readmodel.MutualCandidateRequest{OwnerPubkey: mutualFixtureKey(99)})
	if err != nil || missing.Exhausted || missing.IncompleteReason != "missing_contact_list" || len(missing.Candidates) != 0 {
		t.Fatalf("unknown roster: %+v %v", missing, err)
	}
}

type mutualSnapshotTestTracer struct {
	beforeReciprocal func(context.Context)
}

func (tracer mutualSnapshotTestTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, query pgx.TraceQueryStartData) context.Context {
	if query.SQL == witnessVerificationSQL {
		tracer.beforeReciprocal(ctx)
	}
	return ctx
}

func (mutualSnapshotTestTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestMutualDecisionAsOfPrecedesAcceptanceBetweenReads(t *testing.T) {
	ctx := t.Context()
	pool := relationshipWitnessFixture(t, 3)
	owner, other := mutualFixtureKey(1), mutualFixtureKey(2)
	ownerEvent := setMutualFixtureList(t, pool, 1, []string{other})
	otherEvent := setMutualFixtureList(t, pool, 2, []string{owner})
	witnesses := []readmodel.FollowWitness{{
		FollowPair:    readmodel.FollowPair{FollowerPubkey: other, FollowedPubkey: owner},
		SourceEventID: otherEvent, Status: "present",
	}}
	var acceptedBefore time.Time
	var insertErr error
	cfg := pool.Config()
	cfg.ConnConfig.Tracer = mutualSnapshotTestTracer{beforeReciprocal: func(ctx context.Context) {
		_, insertErr = pool.Exec(ctx, `INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json)
			VALUES($1,$2,3,300,'fixture','','{"tags":[]}')`, mutualFixtureKey(940000), other)
		if insertErr == nil {
			insertErr = pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&acceptedBefore)
		}
	}}
	traced, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer traced.Close()

	decision, err := New(traced).RevalidateMutualFollowWitnesses(ctx, owner, ownerEvent, witnesses)
	if err != nil || insertErr != nil || acceptedBefore.IsZero() {
		t.Fatalf("concurrent acceptance or decision failed: %v, %v, %v", err, insertErr, acceptedBefore)
	}
	if decision.Checked != 1 || decision.IncompleteReason != "" || len(decision.Mismatches) != 0 ||
		decision.AsOf.IsZero() || !decision.AsOf.Before(acceptedBefore) {
		t.Fatalf("decision timestamp must describe the original snapshot, got %+v after %v", decision, acceptedBefore)
	}
	fresh, err := New(pool).RevalidateMutualFollowWitnesses(ctx, owner, ownerEvent, witnesses)
	if err != nil || len(fresh.Mismatches) != 1 || fresh.Mismatches[0].Reason != "source_changed" {
		t.Fatalf("fresh transaction must see accepted winner: %+v, %v", fresh, err)
	}
}
