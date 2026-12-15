package store

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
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

func TestRelayDictionaryApplicationProbe(t *testing.T) {
	if os.Getenv("RUN_RELAY_DICTIONARY_PROBE") != "1" {
		t.Skip("run on the disposable hosted database before other database tests")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 65*time.Second)
	defer cancel()
	dbURL := testDatabaseURL(t)
	legacy := setupSchemaPool(t, ctx, dbURL)
	compact := setupSchemaPool(t, ctx, dbURL)
	if err := dbmigrate.MigrateMatching(ctx, legacy, "relay-text-probe", func(name string) bool { return name < "000177_" }); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, compact, "relay-dictionary-probe"); err != nil {
		t.Fatal(err)
	}
	const original = `
		INSERT INTO event_relays(event_id,relay_url,seen_at,pubkey)
		SELECT $1::text,$2::text,$3::timestamptz,$4::text
		WHERE NOT EXISTS (SELECT FROM spam_accounts WHERE pubkey=$4)
		  AND NOT EXISTS (SELECT FROM confirmed_reply_patterns WHERE author_pubkey=$4)
		ON CONFLICT (event_id,relay_url) DO UPDATE
		SET seen_at=LEAST(event_relays.seen_at,EXCLUDED.seen_at),pubkey=EXCLUDED.pubkey
	`
	c := NewPostgresStore(compact)
	type observation struct {
		id, relay, author string
		at                time.Time
	}
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	const events = 1200
	var fresh, repeats []observation
	relay := func(n int) string {
		if n%5 == 0 {
			return "wss://hot.fixture.invalid/a/long/relay/path"
		}
		return fmt.Sprintf("wss://relay-%d.fixture.invalid", n%29)
	}
	for i := 1; i <= events; i++ {
		eventID, author := fmt.Sprintf("%064x", i), fmt.Sprintf("%064x", i%96)
		first := observation{eventID, relay(i), author, at.Add(time.Duration(i) * time.Second)}
		fresh = append(fresh, first)
		if i%4 == 0 {
			fresh = append(fresh, observation{eventID, relay(i+87) + "/", author, first.at.Add(time.Second)})
		}
		repeat := first
		if i%8 == 0 {
			repeat.at = repeat.at.Add(-time.Hour)
		}
		repeats = append(repeats, repeat)
	}
	for _, v := range []struct {
		name, size string
		pool       *pgxpool.Pool
		write      func(context.Context, string, string, time.Time, string) error
	}{
		{
			"text", "pg_total_relation_size('event_relays')", legacy,
			func(ctx context.Context, id, relay string, at time.Time, author string) error {
				_, err := legacy.Exec(ctx, original, id, relay, at, author)
				return err
			},
		},
		{"dictionary", "pg_total_relation_size('event_relay_sightings') + pg_total_relation_size('event_relay_urls')", compact, c.InsertEventRelayProvenance},
	} {
		if _, err := v.pool.Exec(ctx, `
			INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
			SELECT lpad(to_hex(i),64,'0'),lpad(to_hex(i%96),64,'0'),1796083200,1,'fixture','','{}'
			FROM generate_series(1,$1::integer) f(i)
		`, events); err != nil {
			t.Fatal(err)
		}
		for cycle := range 5 {
			input := repeats
			if cycle == 0 {
				input = fresh
			}
			if _, err := v.pool.Exec(ctx, "CHECKPOINT"); err != nil {
				t.Fatal(err)
			}
			var lsn string
			if err := v.pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&lsn); err != nil {
				t.Fatal(err)
			}
			var times []time.Duration
			for i, o := range input {
				// Spread early movements across ageing passes to keep testing
				// marker maintenance rather than just exact repeat writes.
				if cycle > 1 && i%8 == 0 {
					o.at = o.at.Add(-time.Duration(cycle) * time.Minute)
				}
				start := time.Now()
				if err := v.write(ctx, o.id, o.relay, o.at, o.author); err != nil {
					t.Fatal(err)
				}
				times = append(times, time.Since(start))
			}
			var wal, size int64
			if err := v.pool.QueryRow(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint, "+v.size, lsn).Scan(&wal, &size); err != nil {
				t.Fatal(err)
			}
			slices.Sort(times)
			t.Logf("%s cycle=%d observations=%d wal=%d allocated=%d p95=%v p99=%v",
				v.name, cycle, len(times), wal, size, times[len(times)*95/100-1], times[len(times)*99/100-1])
		}
	}

	var before, after string
	for _, v := range []struct {
		pool *pgxpool.Pool
		out  *string
	}{{legacy, &before}, {compact, &after}} {
		if err := v.pool.QueryRow(ctx, `
			SELECT jsonb_agg(to_jsonb(r) ORDER BY event_id,relay_url)::text FROM event_relays r
		`).Scan(v.out); err != nil {
			t.Fatal(err)
		}
	}
	if before != after {
		t.Fatal("aged provenance, markers or aliases changed across representations")
	}
}
