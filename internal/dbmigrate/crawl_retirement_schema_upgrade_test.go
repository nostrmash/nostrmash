package dbmigrate_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCrawlRetirementSchemaKeepsOrdinaryPurgeAndQualificationState(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "crawl retirement schema"), "crawl_retirement_schema")
	if err := dbmigrate.MigrateMatching(ctx, pool, "173-fixture", func(name string) bool { return name < "000174_" }); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO replaceable_event_purge(event_id,created_at) VALUES ('ordinary', 1);
		UPDATE qualified_audience_publication SET invalidated=true WHERE singleton`); err != nil {
		t.Fatal(err)
	}
	var before uint32
	if err := pool.QueryRow(ctx, "SELECT pg_relation_filenode('replaceable_event_purge')").Scan(&before); err != nil {
		t.Fatal(err)
	}
	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	if _, err := writer.Exec(ctx, "SELECT event_id FROM replaceable_event_purge"); err != nil {
		t.Fatal(err)
	}
	var lockError *pgconn.PgError
	if err := dbmigrate.Migrate(ctx, pool, "174-fixture"); !errors.As(err, &lockError) || lockError.Code != "55P03" {
		t.Fatalf("expected bounded lock refusal, got %v", err)
	}
	if err := writer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	pending, err := dbmigrate.Pending(ctx, pool)
	if err != nil || len(pending) == 0 || pending[0] != "000174_crawl_refresh_retirement.sql" {
		t.Fatalf("unexpected migration after refusal: %v, %v", pending, err)
	}
	if err := dbmigrate.Migrate(ctx, pool, "174-fixture"); err != nil {
		t.Fatal(err)
	}
	var after uint32
	var held, defaults bool
	if err := pool.QueryRow(ctx, `SELECT pg_relation_filenode('replaceable_event_purge'),
		(SELECT phase='disabled' AND invalidated FROM qualified_audience_publication WHERE singleton),
		crawl_retire_wal_bytes IS NULL AND crawl_retire_attempts=0 AND NOT crawl_retire_oversized
		FROM replaceable_event_purge WHERE event_id='ordinary'`).Scan(&after, &held, &defaults); err != nil {
		t.Fatal(err)
	}
	if before != after || !held || !defaults {
		t.Fatalf("unexpected physical or logical change: filenode %d -> %d, qualification held %t, defaults %t", before, after, held, defaults)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO replaceable_event_purge(event_id,created_at) VALUES ('new', 2)
		ON CONFLICT(event_id) DO NOTHING; DELETE FROM replaceable_event_purge WHERE event_id='ordinary'`); err != nil {
		t.Fatal(err)
	}
}

func TestPreserveOpenCrawlDebtAcrossUpgrade(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "crawl obligations"), "crawl_obligations")
	if err := dbmigrate.MigrateMatching(ctx, pool, "185", func(name string) bool { return name < "000186_" }); err != nil {
		t.Fatal(err)
	}
	var before uint32
	if err := pool.QueryRow(ctx, `SELECT pg_relation_filenode('replaceable_event_purge')`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO replaceable_event_purge(event_id,created_at,crawl_retire_wal_bytes,crawl_retire_reserved_at)
 SELECT lpad(to_hex(i),64,'0'),i,33554432,now() FROM generate_series(1,7) i;
 INSERT INTO contact_list_crawl(pubkey,hop,next_eligible_at) VALUES(repeat('c',64),1,now());
 INSERT INTO replaceable_event_purge(event_id,created_at) VALUES('ordinary',8)`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := dbmigrate.Migrate(ctx, pool, "186"); err != nil {
			t.Fatal(err)
		}
		// Legacy winner cleanup must leave existing debt intact even on replay.
		if _, err := pool.Exec(ctx, `DELETE FROM replaceable_event_purge WHERE created_at<=8`); err != nil {
			t.Fatal(err)
		}
		var intact bool
		if err := pool.QueryRow(ctx, `SELECT pg_relation_filenode('replaceable_event_purge')=$1 AND count(*)=7
 AND sum(crawl_retire_wal_bytes)=234881024 AND count(crawl_retire_spent_at)=0
 AND EXISTS(SELECT FROM contact_list_crawl WHERE pubkey=repeat('c',64) AND hop=1) FROM replaceable_event_purge`, before).Scan(&intact); err != nil || !intact {
			t.Fatalf("upgrade lost state or rewrote heap: %v", err)
		}
	}
}
