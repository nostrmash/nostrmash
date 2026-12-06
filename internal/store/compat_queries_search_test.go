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
