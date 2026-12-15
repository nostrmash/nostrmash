package store

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
)

func TestRelayDictionaryUpgradeAndConcurrentAliases(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	if err := dbmigrate.MigrateMatching(ctx, pool, "before-relay-dictionary", func(name string) bool { return name < "000177_" }); err != nil {
		t.Fatal(err)
	}
	first := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	const mainID, sideID, author = "dictionary-event", "dictionary-side", "author"
	for _, id := range []string{mainID, sideID} {
		insertEventRow(t, ctx, pool, id, 1, first.Unix())
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO event_relays(event_id, relay_url, seen_at, pubkey)
		VALUES ($1,'wss://exact.example/',$2,$3),($1,'wss://exact.example',$2,$3)
	`, mainID, first, author); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool, "relay-dictionary"); err != nil {
		t.Fatal(err)
	}
	assertFirstSeenFlags(t, ctx, pool, map[string]bool{
		mainID + "|wss://exact.example":  true,
		mainID + "|wss://exact.example/": false,
	})

	pgStore := NewPostgresStore(pool)
	const hotURL = "wss://new.example/path"
	earliest := first.Add(-time.Hour)
	errs := make(chan error, 12)
	launch := make(chan struct{})
	var wg sync.WaitGroup
	for i := range cap(errs) {
		wg.Go(func() {
			<-launch
			id := mainID
			if i%2 == 1 {
				id = sideID
			}
			errs <- pgStore.InsertEventRelayProvenance(ctx, id, hotURL, earliest.Add(time.Duration(i)*time.Minute), author)
		})
	}
	close(launch)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var dictionaryRows, mainSightings int
	var at time.Time
	if err := pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM event_relay_urls WHERE relay_url=$2),
		       (SELECT count(*) FROM event_relays WHERE event_id=$1),
		       (SELECT seen_at FROM event_relays WHERE event_id=$1 AND relay_url=$2)
	`, mainID, hotURL).Scan(&dictionaryRows, &mainSightings, &at); err != nil {
		t.Fatal(err)
	}
	if dictionaryRows != 1 || mainSightings != 3 || !at.Equal(earliest) {
		t.Fatalf("concurrent result dictionary=%d sightings=%d earliest=%v", dictionaryRows, mainSightings, at)
	}
	assertFirstSeenFlags(t, ctx, pool, map[string]bool{
		mainID + "|" + hotURL:            true,
		mainID + "|wss://exact.example":  false,
		mainID + "|wss://exact.example/": false,
		sideID + "|" + hotURL:            true,
	})
	footprint, err := pgStore.GetAuthorRelayFootprint(ctx, author, 6)
	if err != nil || footprint.RelayCount != 3 || footprint.SeenOnEventCount != 2 || len(footprint.TopRelays) != 3 {
		t.Fatalf("author footprint after alias normalization = %+v, %v", footprint, err)
	}
	deleted, err := pgStore.PurgeStaleEventRelays(ctx, first.Add(time.Hour), 10)
	if err != nil || deleted != 2 {
		t.Fatalf("expiry deleted %d sightings, err=%v", deleted, err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM events WHERE id=$1", mainID); err != nil {
		t.Fatal(err)
	}
	var rows, urls int
	if err := pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM event_relay_sightings), (SELECT count(*) FROM event_relay_urls)
	`).Scan(&rows, &urls); err != nil || rows != 1 || urls != 3 {
		t.Fatalf("after cascade sightings=%d dictionary=%d: %v", rows, urls, err)
	}
}
