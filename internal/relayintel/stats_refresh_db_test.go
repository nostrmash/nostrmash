package relayintel_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/relayintel"
)

func TestStatsRefreshMatchesEffectiveMemberships(t *testing.T) {
	ctx := context.Background()
	pool := repairPool(t, ctx)
	const (
		live     = "1111111111111111111111111111111111111111111111111111111111111111"
		hidden   = "2222222222222222222222222222222222222222222222222222222222222222"
		deleted  = "3333333333333333333333333333333333333333333333333333333333333333"
		legacy   = "4444444444444444444444444444444444444444444444444444444444444444"
		plain    = "5555555555555555555555555555555555555555555555555555555555555555"
		probe    = "6666666666666666666666666666666666666666666666666666666666666666"
		excluded = "7777777777777777777777777777777777777777777777777777777777777777"
		keypkg   = "8888888888888888888888888888888888888888888888888888888888888888"
	)
	ids := []string{live, hidden, deleted, legacy, plain, probe, excluded, keypkg}
	for i, pubkey := range ids {
		id := strings.Repeat(string(rune('a'+i)), 64)
		insertStoredEvent(t, ctx, pool, storedEvent{id: id, pubkey: pubkey, kind: 10002, created: 10})
		if _, err := pool.Exec(ctx, `
			INSERT INTO relay_config_heads (
				pubkey, source_kind, d_tag, event_id, created_at, declaration_source, client_side_only
			) VALUES ($1, 10002, '', $2, 10, 'modern', $3)
		`, pubkey, id, pubkey == hidden); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO relay_role_memberships (
				pubkey, role, url_key, source_kind, d_tag, endpoint_url, endpoint_type,
				source_event_id, created_at, declaration_source, public_safe
			) VALUES ($1, 'public_outbox', $2, 10002, '', $3, 'nostr_relay', $4, 10, 'modern', true)
		`, pubkey, "k-"+pubkey[:8], "wss://"+pubkey[:8]+".example", id); err != nil {
			t.Fatal(err)
		}
	}
	kind3 := strings.Repeat("m", 64)
	insertStoredEvent(t, ctx, pool, storedEvent{id: kind3, pubkey: legacy, kind: 3, created: 9})
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_config_heads (
			pubkey, source_kind, d_tag, event_id, created_at, declaration_source
		) VALUES ($1, 3, '', $2, 9, 'legacy')
	`, legacy, kind3); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_role_memberships (
			pubkey, role, url_key, source_kind, d_tag, endpoint_url, endpoint_type,
			source_event_id, created_at, declaration_source, public_safe
		) VALUES ($1, 'public_inbox', 'legacy-inbox', 3, '', 'wss://legacy.example', 'nostr_relay', $2, 9, 'legacy', true)
	`, legacy, kind3); err != nil {
		t.Fatal(err)
	}
	plainKind3 := strings.Repeat("n", 64)
	insertStoredEvent(t, ctx, pool, storedEvent{id: plainKind3, pubkey: plain, kind: 3, created: 9})
	if _, err := pool.Exec(ctx, `
		DELETE FROM relay_config_heads WHERE pubkey = $1 AND source_kind = 10002
	`, plain); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_config_heads (
			pubkey, source_kind, d_tag, event_id, created_at, declaration_source
		) VALUES ($1, 3, '', $2, 9, 'legacy')
	`, plain, plainKind3); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_role_memberships (
			pubkey, role, url_key, source_kind, d_tag, endpoint_url, endpoint_type,
			source_event_id, created_at, declaration_source, public_safe
		) VALUES ($1, 'public_inbox', 'plain-inbox', 3, '', 'wss://plain.example', 'nostr_relay', $2, 9, 'legacy', true)
	`, plain, plainKind3); err != nil {
		t.Fatal(err)
	}
	deletionID := strings.Repeat("z", 64)
	insertStoredEvent(t, ctx, pool, storedEvent{id: deletionID, pubkey: deleted, kind: 5, created: 20})
	if _, err := pool.Exec(ctx, `
		INSERT INTO deletion_events (event_id, deleter_pubkey, target_event_id, created_at, derivation_version)
		VALUES ($1, $2, $3, 20, 1)
	`, deletionID, deleted, strings.Repeat("c", 64)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO relay_probe_identities (pubkey) VALUES ($1)`, probe); err != nil {
		t.Fatal(err)
	}
	if err := relayintel.RefreshStats(ctx, pool, excluded, 0); err != nil {
		t.Fatal(err)
	}
	var statsRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM relay_role_stats`).Scan(&statsRows); err != nil {
		t.Fatal(err)
	}
	if statsRows == 0 {
		t.Fatal("refresh wrote no role stats")
	}
	var mismatch int
	if err := pool.QueryRow(ctx, `
		WITH expected AS (
			SELECT url_key, role, count(DISTINCT pubkey) AS distinct_users
			FROM relay_effective_memberships
			WHERE public_safe AND endpoint_url <> ''
			  AND pubkey <> $1
			  AND pubkey NOT IN (SELECT pubkey FROM relay_probe_identities)
			GROUP BY url_key, role
		)
		SELECT count(*) FROM (
			SELECT url_key, role, distinct_users FROM expected
			EXCEPT
			SELECT url_key, role, distinct_users FROM relay_role_stats
			UNION ALL
			SELECT url_key, role, distinct_users FROM relay_role_stats
			EXCEPT
			SELECT url_key, role, distinct_users FROM expected
		) diff
	`, excluded).Scan(&mismatch); err != nil {
		t.Fatal(err)
	}
	if mismatch != 0 {
		t.Fatalf("staged rankings differ from relay_effective_memberships in %d rows", mismatch)
	}
	if err := pool.QueryRow(ctx, `
		WITH expected AS (
			SELECT url_key, min(endpoint_url) AS endpoint_url, min(endpoint_type) AS endpoint_type,
			       count(DISTINCT pubkey) AS distinct_users,
			       count(DISTINCT pubkey) FILTER (WHERE role IN ('public_inbox', 'public_outbox')) AS public_distinct_users
			FROM relay_effective_memberships
			WHERE public_safe AND endpoint_url <> '' AND role <> 'blocked'
			  AND pubkey <> $1 AND pubkey NOT IN (SELECT pubkey FROM relay_probe_identities)
			GROUP BY url_key
		), published AS (
			SELECT url_key, endpoint_url, endpoint_type, distinct_users, public_distinct_users
			FROM relay_endpoint_adoption
		)
		SELECT count(*) FROM (
			(TABLE expected EXCEPT ALL TABLE published)
			UNION ALL
			(TABLE published EXCEPT ALL TABLE expected)
		) diff
	`, excluded).Scan(&mismatch); err != nil || mismatch != 0 {
		t.Fatalf("adoption differs from effective memberships in %d rows: %v", mismatch, err)
	}
}

func TestStatsRefreshSkipsARecentSharedSnapshot(t *testing.T) {
	ctx := context.Background()
	pool := repairPool(t, ctx)
	if err := relayintel.RefreshStats(ctx, pool, "", time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := relayintel.RefreshStats(ctx, pool, "", time.Hour); !errors.Is(err, relayintel.ErrStatsFresh) {
		t.Fatalf("second replica error = %v", err)
	}
	if err := relayintel.RecordStatsFailure(ctx, pool, errors.New("boom")); err != nil {
		t.Fatal(err)
	}
	if err := relayintel.RefreshStats(ctx, pool, "", time.Hour); err != nil {
		t.Fatalf("failed refresh was not retried: %v", err)
	}
	if err := relayintel.RefreshStats(ctx, pool, "", time.Hour); !errors.Is(err, relayintel.ErrStatsFresh) {
		t.Fatalf("restarted worker error = %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE relay_intel_snapshot SET computed_at = now() - interval '2 hours'`); err != nil {
		t.Fatal(err)
	}
	if err := relayintel.RefreshStats(ctx, pool, "", time.Hour); err != nil {
		t.Fatalf("elapsed interval did not refresh: %v", err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtext('nostrmash-relay-intel-stats'))`).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	if !locked {
		t.Fatal("test could not hold the statistics lock")
	}
	busy := make(chan error, 1)
	go func() {
		busy <- relayintel.RefreshStats(ctx, pool, "", 0)
	}()
	select {
	case err := <-busy:
		if !errors.Is(err, relayintel.ErrStatsBusy) {
			t.Fatalf("overlapping refresh error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("overlapping refresh blocked instead of skipping")
	}
}

func TestStatsRefreshScopesSettingsToItsTransaction(t *testing.T) {
	ctx := context.Background()
	pool := repairPool(t, ctx)
	if _, err := pool.Exec(ctx, `
		CREATE FUNCTION assert_relay_stats_settings() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF (SELECT setting FROM pg_settings WHERE name = 'statement_timeout') <> '120000' THEN
				RAISE EXCEPTION 'unexpected statement timeout for relay statistics';
			END IF;
			IF current_setting('enable_nestloop') <> 'off' THEN
				RAISE EXCEPTION 'unexpected nested-loop setting for relay statistics';
			END IF;
			RETURN NULL;
		END;
		$$;
		CREATE TRIGGER assert_relay_stats_settings BEFORE INSERT ON relay_role_stats
		FOR EACH STATEMENT EXECUTE FUNCTION assert_relay_stats_settings();
	`); err != nil {
		t.Fatal(err)
	}
	cfg := pool.Config()
	cfg.MaxConns = 1
	cfg.MinConns = 0
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "15s"
	cfg.ConnConfig.RuntimeParams["enable_nestloop"] = "on"
	refreshPool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer refreshPool.Close()
	if err := relayintel.RefreshStats(ctx, refreshPool, "", 0); err != nil {
		t.Fatalf("refresh with production session settings: %v", err)
	}
	var sessionTimeout, sessionNestloop string
	if err := refreshPool.QueryRow(ctx, `
		SELECT (SELECT setting FROM pg_settings WHERE name = 'statement_timeout'),
		       current_setting('enable_nestloop')
	`).Scan(&sessionTimeout, &sessionNestloop); err != nil {
		t.Fatal(err)
	}
	if sessionTimeout != "15000" {
		t.Fatalf("timeout after refresh = %q, want 15000", sessionTimeout)
	}
	if sessionNestloop != "on" {
		t.Fatalf("nested-loop setting after refresh = %q, want on", sessionNestloop)
	}
}

func TestStatsRefreshKeepsPreviousSnapshotOnFailure(t *testing.T) {
	ctx := context.Background()
	pool := repairPool(t, ctx)
	if err := relayintel.RefreshStats(ctx, pool, "", 0); err != nil {
		t.Fatal(err)
	}
	var previous time.Time
	if err := pool.QueryRow(ctx, `SELECT computed_at FROM relay_intel_snapshot WHERE id`).Scan(&previous); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_role_stats (
			url_key, role, endpoint_url, endpoint_type, distinct_users,
			trust_weighted, active_users, modern_users, legacy_users, computed_at
		) VALUES ('old', 'public_inbox', 'wss://old.example', 'nostr_relay',
		          1, 1, 1, 1, 0, now());
		CREATE FUNCTION fail_relay_adoption_for_test() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'simulated adoption failure';
		END;
		$$;
		CREATE TRIGGER fail_relay_adoption_for_test BEFORE INSERT ON relay_endpoint_adoption
		FOR EACH STATEMENT EXECUTE FUNCTION fail_relay_adoption_for_test();
	`); err != nil {
		t.Fatal(err)
	}
	failure := relayintel.RefreshStats(ctx, pool, "", 0)
	if failure == nil {
		t.Fatal("refresh unexpectedly succeeded")
	}
	if err := relayintel.RecordStatsFailure(ctx, pool, failure); err != nil {
		t.Fatal(err)
	}
	var current time.Time
	var hasPreviousRank bool
	if err := pool.QueryRow(ctx, `
		SELECT computed_at,
		       EXISTS (SELECT 1 FROM relay_role_stats WHERE url_key = 'old')
		FROM relay_intel_snapshot WHERE id
	`).Scan(&current, &hasPreviousRank); err != nil {
		t.Fatal(err)
	}
	if !current.Equal(previous) || !hasPreviousRank {
		t.Fatalf("failed refresh changed previous snapshot: timestamp=%s row_retained=%v", current, hasPreviousRank)
	}
}
