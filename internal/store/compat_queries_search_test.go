package store

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/model"
)

func TestSearchProfiles_PrefersLatestMetadataWhenProjectionIsStale(t *testing.T) {
	ctx := context.Background()
	dbURL := testDatabaseURL(t)
	pool := setupSchemaPool(t, ctx, dbURL)
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")

	pgStore := NewPostgresStore(pool)
	now := time.Now().UTC()
	oldEvent := newDiscoveryEvent(
		"meta_search_old",
		"pk_search_stale",
		now.Add(-2*time.Hour),
		0,
		nil,
		`{"name":"old-handle","display_name":"Old Name"}`,
	)
	newEvent := newDiscoveryEvent(
		"meta_search_new",
		"pk_search_stale",
		now.Add(-1*time.Hour),
		0,
		nil,
		`{"name":"fiatjaf","display_name":"fiatjaf"}`,
	)
	for _, event := range []model.Event{oldEvent, newEvent} {
		tags := extractDiscoveryTagsForStoreTest(t, event.RawJSON)
		if err := pgStore.InsertCanonicalEvent(ctx, event, tags, "wss://relay.one", event.FirstSeenAt); err != nil {
			t.Fatalf("insert event %s: %v", event.ID, err)
		}
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO profiles_latest (
			pubkey, metadata_event_id, metadata_created_at, profile_json, name, display_name, about, nip05, derivation_version
		)
		VALUES ($1, $2, $3, $4::jsonb, $5, $6, '', '', 1)
	`, "pk_search_stale", oldEvent.ID, oldEvent.CreatedAt, `{"name":"old-handle","display_name":"Old Name"}`, "old-handle", "Old Name"); err != nil {
		t.Fatalf("seed stale projection: %v", err)
	}

	rows, err := pgStore.SearchProfilesWithOptions(ctx, "fiatjaf", "relevant", 5, 0)
	if err != nil {
		t.Fatalf("SearchProfilesWithOptions: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected one fresh profile match, got %#v", rows)
	}
	if rows[0].MetadataEventID != newEvent.ID {
		t.Fatalf("expected search to prefer latest metadata event, got %#v", rows[0])
	}
}

func TestSearchProfiles_BoundsRecentMetadataWithoutDroppingMatches(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	pgStore := NewPostgresStore(pool)
	now := time.Now().UTC()

	insertProfile := func(id, pubkey, name, about string, ts time.Time) {
		t.Helper()
		event := newDiscoveryEvent(id, pubkey, ts, 0, nil, `{"name":"`+name+`","about":"`+about+`"}`)
		if err := pgStore.InsertCanonicalEvent(ctx, event, nil, "wss://relay.one", event.FirstSeenAt); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO profiles_latest (
				pubkey, metadata_event_id, metadata_created_at, profile_json, name, display_name, about, nip05, derivation_version
			) VALUES ($1, $2, $3, $4::jsonb, $5, '', $6, '', 1)
		`, pubkey, event.ID, event.CreatedAt, event.Content, name, about); err != nil {
			t.Fatalf("project %s: %v", pubkey, err)
		}
	}
	insertProfile("meta_page_alpha", "pk_page_alpha", "alpha", "sharedtoken", now.Add(-3*time.Hour))
	insertProfile("meta_page_beta", "pk_page_beta", "beta", "sharedtoken", now.Add(-2*time.Hour))
	insertProfile("meta_stale_projected", "pk_fresh_name", "stale-handle", "", now.Add(-4*time.Hour))

	fresh := newDiscoveryEvent(
		"meta_fresh_name",
		"pk_fresh_name",
		now.Add(time.Minute),
		0,
		nil,
		`{"name":"fresh-handle"}`,
	)
	if err := pgStore.InsertCanonicalEvent(ctx, fresh, nil, "wss://relay.one", fresh.FirstSeenAt); err != nil {
		t.Fatalf("insert fresh metadata: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
		SELECT 'kind0_flood_' || g::text,
		       'pk_flood_' || g::text,
		       $1,
		       0,
		       'sig',
		       '{"name":"unrelated-flood"}',
		       jsonb_build_object('id', 'kind0_flood_' || g::text)
		FROM generate_series(1, 1200) AS g
	`, now.Unix()); err != nil {
		t.Fatalf("insert kind-0 flood: %v", err)
	}

	searchCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	freshRows, err := pgStore.SearchProfilesWithOptions(searchCtx, "fresh-handle", "relevant", 5, 0)
	if err != nil {
		t.Fatalf("search fresh metadata: %v", err)
	}
	if len(freshRows) != 1 || freshRows[0].MetadataEventID != fresh.ID {
		t.Fatalf("newer metadata inside the catchup limit = %#v", freshRows)
	}

	projected, err := pgStore.SearchProfilesWithOptions(searchCtx, "sharedtoken", "relevant", 1, 0)
	if err != nil {
		t.Fatalf("search first page: %v", err)
	}
	continued, err := pgStore.SearchProfilesWithOptions(searchCtx, "sharedtoken", "relevant", 1, 1)
	if err != nil {
		t.Fatalf("search second page: %v", err)
	}
	if len(projected) != 1 || len(continued) != 1 || projected[0].Pubkey == continued[0].Pubkey {
		t.Fatalf("pagination = %#v / %#v", projected, continued)
	}
	seen := map[string]bool{projected[0].Pubkey: true, continued[0].Pubkey: true}
	if !seen["pk_page_alpha"] || !seen["pk_page_beta"] {
		t.Fatalf("projected matches = %#v / %#v", projected, continued)
	}
	empty, err := pgStore.SearchProfilesWithOptions(searchCtx, "sharedtoken", "relevant", 1, 2)
	if err != nil {
		t.Fatalf("search exhausted page: %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("expected exhausted page, got %#v", empty)
	}

	miss, err := pgStore.SearchProfilesWithOptions(searchCtx, "zzqxvnomatch7dec", "relevant", 5, 0)
	if err != nil {
		t.Fatalf("search miss: %v", err)
	}
	if len(miss) != 0 {
		t.Fatalf("expected no miss hits, got %#v", miss)
	}
}

func TestSearchProjectedProfileMatches(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	pgStore := NewPostgresStore(pool)
	handlers := derivation.NewHandlers(pool)
	key := strings.Repeat("ab", 32)
	now := time.Now().UTC()
	for _, event := range []model.Event{
		newDiscoveryEvent("meta_exact", key, now, 0, nil, `{"name":"Exact"}`),
		newDiscoveryEvent("meta_mention", "related", now, 0, nil, `{"about":"prefix`+strings.ToUpper(key)+`suffix"}`),
		newDiscoveryEvent("meta_other", "other", now, 0, nil, `{"name":"Other"}`),
	} {
		tags := extractDiscoveryTagsForStoreTest(t, event.RawJSON)
		if err := pgStore.InsertCanonicalEvent(ctx, event, tags, "wss://relay.one", event.FirstSeenAt); err != nil {
			t.Fatal(err)
		}
		if err := handlers.ProjectProfilesLatest(ctx, event.ID); err != nil {
			t.Fatal(err)
		}
	}
	for offset, want := range []string{key, "related", ""} {
		rows, err := pgStore.SearchProjectedProfileMatches(ctx, key, 1, offset)
		if err != nil {
			t.Fatal(err)
		}
		if want == "" {
			if len(rows) != 0 {
				t.Fatalf("expected exhausted page, got %v", rows)
			}
		} else if len(rows) != 1 || rows[0].Pubkey != want {
			t.Fatalf("offset %d: want %q, got %v", offset, want, rows)
		}
	}
}
