package store

import (
	"testing"
	"time"
)

func TestCreatorAgeReplaySurvivesProductionRetentionAndCorrectsLateEvidence(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	now := time.Now().UTC().Truncate(time.Second)
	published := now.Add(-35 * 24 * time.Hour).Unix()
	store := NewPostgresStore(pool)

	run := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	insertEngagement := func() {
		t.Helper()
		insertEventRow(t, ctx, pool, "reaction", 7, published+60)
		run(`INSERT INTO reaction_events
			(event_id,target_event_id,reactor_pubkey,created_at,content,derivation_version)
			VALUES ('reaction','note','pub',$1,'+',1)`, published+60)
	}
	purge := func(want int64) {
		t.Helper()
		deleted, err := store.PurgeExpiredEngagementEvents(ctx, now.Add(-32*24*time.Hour), now.Add(-24*time.Hour), 20)
		if err != nil || deleted != want {
			t.Fatalf("retention deleted %d rows, wanted %d: %v", deleted, want, err)
		}
	}
	assertTotals := func(replies, reactions, reposts, zaps, sats int64) {
		t.Helper()
		var result [5]int64
		err := pool.QueryRow(ctx, `
			SELECT replies,reactions,reposts,zaps,sats
			FROM creator_age_totals('note',$1,ARRAY[24])`, published).
			Scan(&result[0], &result[1], &result[2], &result[3], &result[4])
		want := [5]int64{replies, reactions, reposts, zaps, sats}
		if err != nil || result != want {
			t.Fatalf("day totals = %v, want %v: %v", result, want, err)
		}
	}

	insertEventRow(t, ctx, pool, "note", 1, published)
	insertEventRow(t, ctx, pool, "outside", 1, published)
	insertEventRow(t, ctx, pool, "reply", 1, published+100)
	insertEventRow(t, ctx, pool, "repost", 6, published+120)
	insertEventRow(t, ctx, pool, "receipt", 9735, published+180)
	insertEventRow(t, ctx, pool, "late-receipt", 9735, published+86400)
	run(`INSERT INTO creator_age_replay_targets VALUES ('note',$1)`, published+120*86400)
	run(`INSERT INTO reply_count_contributions (source_event_id,target_event_id,derivation_version)
		VALUES ('reply','note',1)`)
	insertEngagement()
	run(`INSERT INTO repost_events (event_id,target_event_id,reposter_pubkey,created_at,derivation_version)
		VALUES ('repost','note','pub',$1,1)`, published+120)
	run(`INSERT INTO zap_receipts (zap_receipt_id,created_at,event_id,sender_pubkey,amount_sats,derivation_version)
		VALUES ('receipt',$1,'note','payer',21,1),('late-receipt',$2,'note','payer',90,1)`, published+180, published+86400)
	run(`INSERT INTO creator_event_milestones VALUES ('note',24,true,$1,1,1,1,1,21)`, now.Add(-24*time.Hour))
	run(`INSERT INTO creator_post_age_series VALUES ('note',$1,24,
		'[{"hour":24,"covered":true,"replies":1,"reactions":1,"reposts":1,"zaps":1,"sats":21}]')`, now.Add(-24*time.Hour))
	purge(4)
	assertTotals(1, 1, 1, 1, 21)

	// A repeated delivery can be present in both storage generations.
	insertEngagement()
	assertTotals(1, 1, 1, 1, 21)
	purge(1)
	run(`INSERT INTO deletion_events (event_id,deleter_pubkey,target_event_id,created_at,derivation_version)
		VALUES ('false-delete','payer','receipt',1,1)`)
	assertTotals(1, 1, 1, 1, 21)
	run(`INSERT INTO deletion_events (event_id,deleter_pubkey,target_event_id,created_at,derivation_version)
		VALUES ('remove-reaction','pub','reaction',2,1),('remove-receipt','pub','receipt',3,1)`)
	run(`DELETE FROM deletion_events WHERE event_id IN ('remove-reaction','remove-receipt')`)
	assertTotals(1, 0, 1, 0, 0)

	// A late parent resolution and a newly indexed, within-horizon receipt
	// change the original checkpoint despite the age of the content.
	run(`UPDATE reply_count_contributions SET target_event_id='outside' WHERE source_event_id='reply'`)
	insertEventRow(t, ctx, pool, "backfill", 9735, published+240)
	run(`INSERT INTO zap_receipts (zap_receipt_id,created_at,event_id,sender_pubkey,amount_sats,derivation_version)
		VALUES ('backfill',$1,'note','',9,1)`, published+240)
	purge(1)
	assertTotals(0, 0, 1, 1, 9)

	// Closing the replay window must save the corrected counts even if
	// nobody has opened Analytics since the corrections arrived.
	run(`UPDATE creator_age_replay_targets SET replay_until=$1 WHERE event_id='note'`, now.Add(-time.Hour).Unix())
	purge(0)
	var milestoneSats, curveSats, archived int64
	var milestoneCovered, curveCovered bool
	err := pool.QueryRow(ctx, `
		SELECT m.sats,(s.points->0->>'sats')::bigint,m.covered,(s.points->0->>'covered')::boolean,
		    (SELECT count(*) FROM creator_age_archived_contributions)
		FROM creator_event_milestones m JOIN creator_post_age_series s ON s.event_id=m.event_id
		WHERE m.event_id='note' AND m.hours=24`).
		Scan(&milestoneSats, &curveSats, &milestoneCovered, &curveCovered, &archived)
	if err != nil || milestoneSats != 9 || curveSats != 9 || !milestoneCovered || !curveCovered || archived != 0 {
		t.Fatalf("close lost the corrected snapshots: milestone %d, curve %d, coverage %v/%v, archive %d: %v",
			milestoneSats, curveSats, milestoneCovered, curveCovered, archived, err)
	}
}
