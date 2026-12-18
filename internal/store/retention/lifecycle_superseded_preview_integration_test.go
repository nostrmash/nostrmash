package retention_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/store/retention"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestLifecycleSupersededPreviewUsesProposalClocksAndExactWinner(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "superseded lifecycle"), "lifecycle_versions")
	derivationbootstrap.MustMigrate(t, ctx, pool, "lifecycle-versions-fixture")
	now := time.Now().UTC()
	old := now.AddDate(0, 0, -100)
	author := fmt.Sprintf("%064x", 501)
	notProjected := fmt.Sprintf("%064x", 502)
	for _, row := range []struct {
		id, kind int
		author   string
		seen     time.Time
	}{
		{1, 0, author, old}, {2, 0, author, old}, {3, 0, author, old}, {4, 0, author, now},
		{5, 0, notProjected, old}, {6, 3, author, old}, {7, 3, author, old},
	} {
		id := fmt.Sprintf("%064x", row.id)
		if _, err := pool.Exec(ctx, `INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json,first_seen_at)
		    VALUES($1,$2,$3,$4,'','fixture','{"tags":[]}'::jsonb,$5)`, id, row.author, old.Unix(), row.kind, row.seen); err != nil {
			t.Fatal(err)
		}
	}
	for _, winner := range []struct{ id, kind int }{{2, 0}, {6, 3}} {
		if _, err := pool.Exec(ctx, `INSERT INTO replaceable_state(pubkey,kind,d_tag,event_id,created_at,derivation_version)
		    VALUES($1,$2,'',$3,$4,1)`, author, winner.kind, fmt.Sprintf("%064x", winner.id), old.Unix()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `DELETE FROM replaceable_event_purge`); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int{1, 3, 4, 5, 7, 8} {
		if _, err := pool.Exec(ctx, `INSERT INTO replaceable_event_purge(event_id,created_at) VALUES($1,$2)`, fmt.Sprintf("%064x", id), old.Unix()); err != nil {
			t.Fatal(err)
		}
	}
	st := retention.New(pool)
	days := 90
	policy := lifecycle.Effective{Generation: 4, Retention: map[lifecycle.Family]lifecycle.Horizon{
		lifecycle.Superseded: {Mode: lifecycle.Finite, Days: &days},
	}}
	result, err := st.PreviewSupersededLifecycle(ctx, policy, now, retention.SupersededCursor{}, 3)
	if err != nil || result.Scanned != 3 || result.LocallyClear != 1 || result.LocallyClearJSON == 0 ||
		result.Protected["winner_unproved"] != 1 || result.Protected["clock"] != 1 {
		t.Fatalf("first page: %+v %v", result, err)
	}
	next, err := st.PreviewSupersededLifecycle(ctx, policy, now, result.Next, 3)
	if err != nil || next.Scanned != 3 || next.LocallyClear != 0 || next.Protected["winner_unproved"] != 1 ||
		next.Protected["graph_enforcement_or_product_proof"] != 1 || next.Protected["missing_source"] != 1 {
		t.Fatalf("next page: %+v %v", next, err)
	}
	policy.Retention[lifecycle.Superseded] = lifecycle.Horizon{Mode: lifecycle.Unlimited}
	archive, err := st.PreviewSupersededLifecycle(ctx, policy, now, retention.SupersededCursor{}, 3)
	if err != nil || archive.Mode != lifecycle.Unlimited || archive.Scanned != 0 {
		t.Fatalf("unlimited does not create expiry candidates: %+v %v", archive, err)
	}
	var events, queued int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM events),(SELECT count(*) FROM replaceable_event_purge)`).Scan(&events, &queued); err != nil || events != 7 || queued != 6 {
		t.Fatalf("observation changed lifecycle state: events=%d queued=%d err=%v", events, queued, err)
	}
}
