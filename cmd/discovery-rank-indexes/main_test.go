package main

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestRankRotationKeepsOneSuccessorUntilPublication(t *testing.T) {
	active := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	for _, elapsed := range []int{89, 90, 91, 95, 121, 122} {
		got, prior, err := nextFloor(active.AddDate(0, 0, elapsed), "", active.Format(time.DateOnly))
		if elapsed == 122 {
			if err == nil {
				t.Fatal("overdue rotation did not require a fresh floor")
			}
			continue
		}
		want := active
		if elapsed >= 91 {
			want = active.AddDate(0, 0, 60)
		}
		if err != nil || !got.Equal(want) || prior != active.Format(time.DateOnly) {
			t.Fatalf("age %d got %v, %q, %v, want %v", elapsed, got, prior, err, want)
		}
	}
}

func TestRankIndexGenerationConcurrentBuildAndResume(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close(ctx) }()
	schema := pgx.Identifier{fmt.Sprintf("rank_generation_%d", time.Now().UnixNano())}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema.Sanitize()); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = admin.Exec(ctx, "DROP SCHEMA "+schema.Sanitize()+" CASCADE") }()
	if _, err := admin.Exec(ctx, "CREATE TABLE "+schema.Sanitize()+`.note_discovery_stats (
		event_id text PRIMARY KEY, created_at bigint NOT NULL, primary_language text,
		score_24h float8, score_7d float8, score_30d float8)`); err != nil {
		t.Fatal(err)
	}
	// The production CLI receives a scoped connection, including search_path.
	config, err := pgx.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	config.RuntimeParams["search_path"] = schema[0]
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	day := time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, -31)
	for _, index := range generation(day) {
		valid, err := verifyIndex(ctx, conn, schema[0], index, day.Unix())
		if err != nil || valid {
			t.Fatalf("missing candidate: valid=%v err=%v", valid, err)
		}
		sql := fmt.Sprintf("CREATE INDEX CONCURRENTLY %s ON note_discovery_stats USING btree (%s) WHERE %s",
			pgx.Identifier{index.name}.Sanitize(), index.keys, index.predicate(day.Unix()))
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			valid, err := verifyIndex(ctx, conn, schema[0], index, day.Unix())
			if err != nil || !valid {
				t.Fatalf("expected valid index: valid=%v err=%v", valid, err)
			}
		}
		if _, err := verifyIndex(ctx, conn, schema[0], index, day.Unix()+1); err == nil {
			t.Fatal("candidate with wrong floor passed")
		}
	}
}
