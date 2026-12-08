package relayintel_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/relayintel"
)

func TestReconcileAfterUpgradeVisitsOnlyFlaggedHeadsWhenDue(t *testing.T) {
	ctx := context.Background()
	pool := repairPool(t, ctx)
	pubkey := strings.Repeat("c", 64)
	eventID := strings.Repeat("d", 64)
	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
		VALUES ($1, $2, 1000, $3, repeat('a', 128), '',
		        jsonb_build_object('id', $1::text, 'pubkey', $2::text, 'kind', $3::int, 'created_at', 1000,
		            'tags', jsonb_build_array(jsonb_build_array('r', 'wss://flagged.example'))))
	`, eventID, pubkey, relayintel.KindPublicRelayList); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO replaceable_state (pubkey, kind, d_tag, event_id, created_at, derivation_version)
		VALUES ($1, $2, '', $3, 1000, 1)
	`, pubkey, relayintel.KindPublicRelayList, eventID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_config_heads (
			pubkey, source_kind, d_tag, event_id, created_at, declaration_source,
			needs_replay, membership_count
		) VALUES ($1, $2, '', $3, 1000, 'modern', true, 0)
	`, pubkey, relayintel.KindPublicRelayList, eventID); err != nil {
		t.Fatal(err)
	}
	for _, kind := range relayintel.BackfillKinds() {
		if _, err := pool.Exec(ctx, `
			INSERT INTO relay_intel_backfill_cursor (source_kind, done) VALUES ($1, true)
		`, kind); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_intel_work_cursor (
			work_name, idle, next_run_at, cursor_tag
		) VALUES ('projection_reconcile', true, now() + interval '15 minutes', 'membership_v1')
	`); err != nil {
		t.Fatal(err)
	}
	visited := 0
	relayintel.SetReconcileRowHook(func(string, int, string) { visited++ })
	t.Cleanup(func() { relayintel.SetReconcileRowHook(nil) })
	if err := relayintel.BackfillBatch(ctx, pool, 10); err != nil {
		t.Fatal(err)
	}
	if visited != 0 {
		t.Fatalf("reconcile ran before it was due, visits=%d", visited)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE relay_intel_work_cursor
		SET next_run_at = now() - interval '1 second'
		WHERE work_name = 'projection_reconcile'
	`); err != nil {
		t.Fatal(err)
	}
	if err := relayintel.BackfillBatch(ctx, pool, 10); err != nil {
		t.Fatal(err)
	}
	if visited != 1 {
		t.Fatalf("flagged head visits=%d", visited)
	}
}

func TestReconcileAdvancesPastFullWindowWithoutActionableHeads(t *testing.T) {
	ctx := context.Background()
	pool := repairPool(t, ctx)
	const lastAlreadyProjected = 1024
	const pendingHeads = 3

	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
		SELECT lpad(i::text, 64, '0'), lpad((10000+i)::text, 64, '0'), 1000, $1,
		       repeat('a', 128), '',
		       jsonb_build_object('id', lpad(i::text, 64, '0'), 'kind', $1::integer, 'tags',
		                         jsonb_build_array(jsonb_build_array('r', 'wss://reconcile.example')))
		FROM generate_series(1, $2::integer) AS i
	`, relayintel.KindPublicRelayList, lastAlreadyProjected+pendingHeads); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO replaceable_state (pubkey, kind, d_tag, event_id, created_at, derivation_version)
		SELECT pubkey, kind, '', id, created_at, 1 FROM events
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_config_heads
		  (pubkey, source_kind, d_tag, event_id, created_at, declaration_source, membership_count)
		SELECT pubkey, kind, '', id, created_at, 'modern', 0 FROM events
		WHERE pubkey <= $1
	`, fmt.Sprintf("%064d", 10000+lastAlreadyProjected)); err != nil {
		t.Fatal(err)
	}
	var kinds []int32
	for _, kind := range relayintel.BackfillKinds() {
		kinds = append(kinds, int32(kind))
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_intel_backfill_cursor (source_kind, done)
		SELECT unnest($1::int[]), true
		ON CONFLICT (source_kind) DO UPDATE SET done = true
	`, kinds); err != nil {
		t.Fatal(err)
	}

	check := func(wantCursor string, wantIdle bool, wantProjected int) {
		t.Helper()
		var cursor string
		var idle bool
		var projected int
		if err := pool.QueryRow(ctx, `
			SELECT cursor_pubkey, idle, (SELECT count(*) FROM relay_config_heads)
			FROM relay_intel_work_cursor WHERE work_name = 'projection_reconcile'
		`).Scan(&cursor, &idle, &projected); err != nil {
			t.Fatal(err)
		}
		if cursor != wantCursor || idle != wantIdle || projected != wantProjected {
			t.Fatalf("cursor=%s idle=%t projected=%d, want cursor=%s idle=%t projected=%d",
				cursor, idle, projected, wantCursor, wantIdle, wantProjected)
		}
	}

	const batch = 2
	if err := relayintel.BackfillBatch(ctx, pool, batch); err != nil {
		t.Fatal(err)
	}
	check(fmt.Sprintf("%064d", 10000+lastAlreadyProjected), false, lastAlreadyProjected)

	if err := relayintel.BackfillBatch(ctx, pool, batch); err != nil {
		t.Fatal(err)
	}
	check(fmt.Sprintf("%064d", 10000+lastAlreadyProjected+batch), false, lastAlreadyProjected+batch)

	if err := relayintel.BackfillBatch(ctx, pool, batch); err != nil {
		t.Fatal(err)
	}
	check("", true, lastAlreadyProjected+pendingHeads)
}

func TestReconcileSkipsDTagsForNonAddressableKinds(t *testing.T) {
	ctx := context.Background()
	pool := repairPool(t, ctx)
	pubkey := strings.Repeat("a", 64)
	ordinaryID := strings.Repeat("b", 64)
	addressableID := strings.Repeat("c", 64)
	insertStoredEvent(t, ctx, pool, storedEvent{
		id: ordinaryID, pubkey: pubkey, kind: relayintel.KindPublicRelayList, created: 1000,
		tags: [][]string{{"d", "list"}},
	})
	insertStoredEvent(t, ctx, pool, storedEvent{
		id: addressableID, pubkey: pubkey, kind: relayintel.KindRelaySet, created: 1000,
		tags: [][]string{{"d", "list"}},
	})
	if _, err := pool.Exec(ctx, `
		INSERT INTO replaceable_state (pubkey, kind, d_tag, event_id, created_at, derivation_version)
		SELECT pubkey, kind, 'list', id, created_at, 1 FROM events
	`); err != nil {
		t.Fatal(err)
	}
	if err := relayintel.BackfillBatch(ctx, pool, 10); err != nil {
		t.Fatal(err)
	}
	status, err := relayintel.ReadProjectionReconcileStatus(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if !status.UpgradeComplete || !status.Idle || !status.IntegrityRecorded {
		t.Fatalf("reconcile did not finish: %+v", status)
	}
	var projectedID string
	if err := pool.QueryRow(ctx, `SELECT event_id FROM relay_config_heads WHERE pubkey = $1 AND d_tag = 'list'`, pubkey).Scan(&projectedID); err != nil {
		t.Fatal(err)
	}
	if projectedID != addressableID {
		t.Fatalf("projected event = %s, want %s", projectedID, addressableID)
	}
}
