package relayintel_test

import (
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/relayintel"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestRelayMembershipReconciliationPreservesProofAndRepairsRows(t *testing.T) {
	ctx := t.Context()
	pool := repairPool(t, ctx)
	owner := repairHex(9500)
	input := func(id int, created int64, extraRelay string) relayintel.EventInput {
		in := relayintel.EventInput{Pubkey: owner, EventID: repairHex(id), Kind: relayintel.KindPublicRelayList, CreatedAt: created,
			Tags: [][]string{{"r", "wss://kept.example", "read"}, {"r", extraRelay, "write"}}}
		insertStoredEvent(t, ctx, pool, storedEvent{id: in.EventID, pubkey: in.Pubkey, kind: in.Kind, created: in.CreatedAt, tags: in.Tags})
		return in
	}
	first := input(9501, 10, "wss://old.example")
	next := input(9502, 20, "wss://old.example")
	changed := input(9503, 30, "wss://new.example")

	type writes struct{ inserted, updated, deleted int64 }
	project := func(in relayintel.EventInput, expected writes) {
		t.Helper()
		var before, after writes
		const stock = `SELECT n_tup_ins, n_tup_upd, n_tup_del
			FROM pg_stat_xact_user_tables WHERE relid='relay_role_memberships'::regclass`
		if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if err := tx.QueryRow(ctx, stock).Scan(&before.inserted, &before.updated, &before.deleted); err != nil {
				return err
			}
			if err := relayintel.Project(ctx, tx, in); err != nil {
				return err
			}
			return tx.QueryRow(ctx, stock).Scan(&after.inserted, &after.updated, &after.deleted)
		}); err != nil {
			t.Fatal(err)
		}
		observed := writes{after.inserted - before.inserted, after.updated - before.updated, after.deleted - before.deleted}
		if observed != expected {
			t.Fatalf("membership writes for timestamp %d: %+v, want %+v", in.CreatedAt, observed, expected)
		}
	}
	project(first, writes{inserted: 2})
	project(first, writes{})
	project(next, writes{updated: 2})
	project(changed, writes{inserted: 1, updated: 1, deleted: 1})
	project(first, writes{})

	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM relay_role_memberships
		WHERE pubkey=$1 AND source_event_id=$2 AND created_at=$3
		  AND endpoint_url IN ('wss://kept.example','wss://new.example')`, owner, changed.EventID, changed.CreatedAt).Scan(&count); err != nil || count != 2 {
		t.Fatalf("winning membership and proof counts: %d %v", count, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE relay_role_memberships SET public_safe=false
		WHERE pubkey=$1 AND endpoint_url='wss://kept.example'`, owner); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM relay_role_memberships
		WHERE pubkey=$1 AND endpoint_url='wss://new.example'`, owner); err != nil {
		t.Fatal(err)
	}
	project(changed, writes{inserted: 1, updated: 1})
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM relay_role_memberships
		WHERE pubkey=$1 AND source_event_id=$2 AND public_safe`, owner, changed.EventID).Scan(&count); err != nil || count != 2 {
		t.Fatalf("restored winning membership counts: %d %v", count, err)
	}
	project(changed, writes{})
}

// BenchmarkRelayMembershipReplay measures a winner with 24 ordinary relay URLs.
// Compare revisions in an otherwise idle disposable cluster using -benchtime=100x.
func BenchmarkRelayMembershipReplay(b *testing.B) {
	ctx := b.Context()
	pool := dbtest.SetupSchemaPool(b, ctx, dbtest.DatabaseURL(b, "relay membership replay"), "relay_replay_bench")
	if err := dbmigrate.Migrate(ctx, pool, "relay-replay-bench"); err != nil {
		b.Fatal(err)
	}
	in := relayintel.EventInput{Pubkey: repairHex(9510), EventID: repairHex(9511), Kind: relayintel.KindPublicRelayList, CreatedAt: 10}
	for i := 1; i <= 24; i++ {
		in.Tags = append(in.Tags, []string{"r", fmt.Sprintf("wss://relay-%d.example", i)})
	}
	if _, err := pool.Exec(ctx, `INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json)
		VALUES($1,$2,$3,$4,repeat('ab',64),'','{}'::jsonb)`, in.EventID, in.Pubkey, in.Kind, in.CreatedAt); err != nil {
		b.Fatal(err)
	}
	apply := func() {
		if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return relayintel.Project(ctx, tx, in) }); err != nil {
			b.Fatal(err)
		}
	}
	apply()
	var start string
	if err := pool.QueryRow(ctx, `SELECT pg_current_wal_insert_lsn()::text`).Scan(&start); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		apply()
	}
	b.StopTimer()
	var wal int64
	if err := pool.QueryRow(ctx, `SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint`, start).Scan(&wal); err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(wal)/float64(b.N), "wal_B/op")
}
