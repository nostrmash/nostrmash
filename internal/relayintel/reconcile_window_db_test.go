package relayintel_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/nostrmash/nostrmash/internal/relayintel"
)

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
