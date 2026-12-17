package store

import (
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestHistoryCounterReceiptHorizonPopulationAndBoundary(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "history receipt horizon"), "history_receipts")
	if err := Migrate(ctx, pool, "history-receipts"); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := pool.Exec(ctx, `
		INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json) VALUES ('live','author',1,1,'','','{}')
	`); err != nil {
		t.Fatal(err)
	}
	boundary := now.AddDate(0, 0, -35)
	if _, err := pool.Exec(ctx, `
		INSERT INTO applied_stat_deltas(event_id,projection,applied_at)
		VALUES ('live','kind_activity',$1),('outside','kind_activity',$1),
		       ('at','kind_activity',$2),('within','event_attribute_daily',$3),
		       ('reversible','author_activity_daily',$3),('creator','creator_age',$3)
	`, boundary.Add(-time.Microsecond), boundary, boundary.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	store := NewPostgresStore(pool)
	if n, more, err := store.PruneOrphanedAppliedStatDeltasWithCounterHorizon(ctx, now.Add(-time.Hour), now, 32); err != nil || more || n != 3 {
		t.Fatalf("removed=%d more=%t err=%v", n, more, err)
	}
	var remained []string
	if err := pool.QueryRow(ctx, `SELECT array_agg(event_id ORDER BY event_id) FROM applied_stat_deltas`).Scan(&remained); err != nil {
		t.Fatal(err)
	}
	if len(remained) != 3 || remained[0] != "at" || remained[1] != "live" || remained[2] != "within" {
		t.Fatalf("wrong retained keys %v", remained)
	}
}

func TestCompactExactHistoryReceiptAllocation(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "compact history receipts"), "compact_receipts")
	if _, err := pool.Exec(ctx, `
		CREATE TABLE text_receipts(event_id text NOT NULL, projection text NOT NULL, expires_at timestamptz NOT NULL,
		                           PRIMARY KEY(event_id,projection));
		CREATE INDEX ON text_receipts(expires_at);
		CREATE TABLE compact_receipts(event_id bytea NOT NULL CHECK(octet_length(event_id)=32),
		                              projection smallint NOT NULL CHECK(projection IN (1,2)),
		                              expires_at timestamptz NOT NULL, PRIMARY KEY(event_id,projection));
		CREATE INDEX ON compact_receipts(expires_at);
		INSERT INTO text_receipts
		SELECT md5(i::text)||md5('receipt'||i),p,now()+make_interval(secs=>i::float8)
		FROM generate_series(1,15000) i CROSS JOIN (VALUES ('kind_activity'),('event_attribute_daily')) p(p);
		INSERT INTO compact_receipts
		SELECT decode(event_id,'hex'),CASE projection WHEN 'kind_activity' THEN 1 ELSE 2 END,expires_at
		FROM text_receipts;
	`); err != nil {
		t.Fatal(err)
	}
	var legacy, compact, mismatches int64
	if err := pool.QueryRow(ctx, `
		SELECT pg_total_relation_size('text_receipts'),pg_total_relation_size('compact_receipts'),
		       (SELECT count(*) FROM (
		           SELECT decode(event_id,'hex') AS event_id,
		                  CASE projection WHEN 'kind_activity' THEN 1 ELSE 2 END::smallint AS projection,expires_at
		           FROM text_receipts
		           EXCEPT SELECT event_id,projection,expires_at FROM compact_receipts
		       ) difference)
	`).Scan(&legacy, &compact, &mismatches); err != nil || mismatches != 0 {
		t.Fatalf("text=%d compact=%d mismatches=%d err=%v", legacy, compact, mismatches, err)
	}
	tag, err := pool.Exec(ctx, `
		INSERT INTO compact_receipts SELECT * FROM compact_receipts WHERE projection=1 LIMIT 1
		ON CONFLICT (event_id,projection) DO NOTHING
	`)
	if err != nil || tag.RowsAffected() != 0 {
		t.Fatalf("exact replay accepted: %v, %v", tag, err)
	}
	t.Logf("exact receipt allocation sample rows=30000 text=%d compact=%d", legacy, compact)
}
