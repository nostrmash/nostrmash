package replay_test

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/replay"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestLegacyReplayRefusesACanonicalFrontier(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	if _, err := pool.Exec(ctx, "UPDATE lifecycle_policy_state SET canonical_closed_before=100 WHERE singleton"); err != nil {
		t.Fatal(err)
	}
	runner, err := replay.NewRunner(nil, pool, replayValidationOptions())
	if err != nil {
		t.Fatal(err)
	}
	if result, err := runner.ReplayFixturePath(ctx, "testdata/relay_payloads/basic_flow.ndjson"); err == nil || !strings.Contains(err.Error(), "separate recovery authority") || result.EntriesReplayed != 0 {
		t.Fatalf("closed history replay result %+v, error %v", result, err)
	}
	var events int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM events").Scan(&events); err != nil || events != 0 {
		t.Fatalf("closed replay left %d canonical events: %v", events, err)
	}
}

func TestReplayFixtureMatchesGoldenSnapshot(t *testing.T) {
	ctx := context.Background()
	dbURL := testDatabaseURL(t)
	pool := setupSchemaPool(t, ctx, dbURL)
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	runner, err := replay.NewRunner(nil, pool, replayValidationOptions())
	if err != nil {
		t.Fatalf("new replay runner: %v", err)
	}

	fixturePath := "testdata/relay_payloads/basic_flow.ndjson"
	result, err := runner.ReplayFixturePath(ctx, fixturePath)
	if err != nil {
		t.Fatalf("replay fixture: %v", err)
	}
	if result.EntriesReplayed != 3 {
		t.Fatalf("unexpected replay entry count: got=%d want=3", result.EntriesReplayed)
	}
	if result.JobsProcessed != 1 {
		t.Fatalf("unexpected processed jobs: got=%d want=1", result.JobsProcessed)
	}

	got, err := replay.CaptureStateSnapshot(ctx, pool)
	if err != nil {
		t.Fatalf("capture replay state snapshot: %v", err)
	}
	want := readGoldenSnapshot(t, "testdata/golden/basic_flow_snapshot.json")
	if !reflect.DeepEqual(got, want) {
		gotJSON, _ := json.MarshalIndent(got, "", "  ")
		wantJSON, _ := json.MarshalIndent(want, "", "  ")
		t.Fatalf("snapshot mismatch\n--- got ---\n%s\n--- want ---\n%s", gotJSON, wantJSON)
	}
}

func TestReplayIsDeterministicAcrossFreshSchemas(t *testing.T) {
	ctx := context.Background()
	dbURL := testDatabaseURL(t)
	fixturePath := "testdata/relay_payloads/basic_flow.ndjson"

	first := runReplayAndSnapshot(t, ctx, dbURL, fixturePath)
	second := runReplayAndSnapshot(t, ctx, dbURL, fixturePath)
	if !reflect.DeepEqual(first, second) {
		firstJSON, _ := json.MarshalIndent(first, "", "  ")
		secondJSON, _ := json.MarshalIndent(second, "", "  ")
		t.Fatalf("replay snapshots differ between runs\n--- first ---\n%s\n--- second ---\n%s", firstJSON, secondJSON)
	}
}

func TestReplayProjectsEventHashtags(t *testing.T) {
	ctx := context.Background()
	dbURL := testDatabaseURL(t)
	pool := setupSchemaPool(t, ctx, dbURL)
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	runner, err := replay.NewRunner(nil, pool, replayValidationOptions())
	if err != nil {
		t.Fatalf("new replay runner: %v", err)
	}
	if _, err := runner.ReplayFixturePath(ctx, "testdata/relay_payloads/basic_flow.ndjson"); err != nil {
		t.Fatalf("replay fixture: %v", err)
	}

	var count int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM event_hashtags
		WHERE hashtag = 'test'
	`).Scan(&count); err != nil {
		t.Fatalf("count replayed hashtag rows: %v", err)
	}
	if count != 1 {
		t.Fatalf("unexpected replayed hashtag row count: got=%d want=1", count)
	}
}

func runReplayAndSnapshot(t *testing.T, ctx context.Context, dbURL, fixturePath string) replay.StateSnapshot {
	t.Helper()
	pool := setupSchemaPool(t, ctx, dbURL)
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	runner, err := replay.NewRunner(nil, pool, replayValidationOptions())
	if err != nil {
		t.Fatalf("new replay runner: %v", err)
	}
	if _, err := runner.ReplayFixturePath(ctx, fixturePath); err != nil {
		t.Fatalf("replay fixture: %v", err)
	}
	snapshot, err := replay.CaptureStateSnapshot(ctx, pool)
	if err != nil {
		t.Fatalf("capture replay state snapshot: %v", err)
	}
	return snapshot
}

func replayValidationOptions() nostr.Options {
	return nostr.Options{}
}

func readGoldenSnapshot(t *testing.T, path string) replay.StateSnapshot {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden file: %v", err)
	}
	var snapshot replay.StateSnapshot
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		t.Fatalf("decode golden file: %v", err)
	}
	return snapshot
}

func setupSchemaPool(t *testing.T, ctx context.Context, dbURL string) *pgxpool.Pool {
	t.Helper()
	return dbtest.SetupSchemaPool(t, ctx, dbURL, "replay")
}

func testDatabaseURL(t *testing.T) string {
	t.Helper()
	return dbtest.DatabaseURL(t, "replay")
}
