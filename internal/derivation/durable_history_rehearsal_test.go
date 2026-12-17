package derivation_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestDurableHistoricalWriteCost(t *testing.T) {
	const batch = 128
	now := time.Now().UTC()
	date := now.Truncate(24*time.Hour).AddDate(0, 0, -2)
	day := date.Format(time.DateOnly)
	stored, census := make([]model.Event, batch), make([]model.Event, batch)
	for i := range stored {
		key, _ := btcec.PrivKeyFromBytes([]byte{27, byte(i % 16)})
		stored[i] = signedHistoryEvent(t, key, 0, date.Add(time.Duration(i)*time.Second), now,
			fmt.Sprintf(`{"name":"durable stored %d"}`, i))
		census[i] = signedHistoryEvent(t, key, 0, date.Add(time.Duration(i)*time.Second), now,
			fmt.Sprintf(`{"name":"durable census %d"}`, i))
	}
	modes := []string{"legacy", "shadow", "authority", "text_authority"}
	for pair := range 5 {
		for i := range modes {
			mode := modes[(pair+i)%len(modes)]
			t.Run(fmt.Sprintf("%d_%s", pair+1, mode), func(t *testing.T) {
				ctx := t.Context()
				pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
				derivationbootstrap.MustMigrate(t, ctx, pool, "durable-history-cost")
				if mode == "text_authority" {
					// Keep the full exact contract, keys and indexes. This
					// control stores the 64 UTF-8 bytes instead of decoding them.
					if _, err := pool.Exec(ctx, `
						CREATE OR REPLACE FUNCTION historical_exact_key(id text) RETURNS bytea
						LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
						    SELECT CASE WHEN id COLLATE "C" ~ '^[0-9a-f]{64}$'
						                THEN decode('01','hex') || convert_to(id,'UTF8')
						                ELSE decode('01' || repeat('00',32),'hex') || convert_to(id,'UTF8') END
						$$
					`); err != nil {
						t.Fatal(err)
					}
				}
				if mode != "legacy" {
					if _, err := pool.Exec(ctx, `
						INSERT INTO historical_effect_scope(epoch,first_day,filter_version,derivation_version,closed_through,authority_from)
						VALUES('history-test',$1::date,'fixture',1,$1::date-1,CASE WHEN $2 THEN $1::date END)
					`, day, mode == "authority" || mode == "text_authority"); err != nil {
						t.Fatal(err)
					}
					if _, err := pool.Exec(ctx, "SELECT historical_open_day($1::date)", day); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := pool.Exec(ctx, "CHECKPOINT"); err != nil {
					t.Fatal(err)
				}
				var before string
				if err := pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&before); err != nil {
					t.Fatal(err)
				}
				s, h := store.NewPostgresStore(pool), derivation.NewHandlers(pool)
				errs := make(chan error, 2)
				start := time.Now()
				go func() {
					for _, ev := range stored {
						if err := s.InsertCanonicalEvent(ctx, ev, nil, "wss://relay.fixture", now); err != nil {
							errs <- err
							return
						}
						if err := h.ProjectEventAttributes(ctx, ev.ID); err != nil {
							errs <- err
							return
						}
					}
					errs <- nil
				}()
				go func() {
					for _, ev := range census {
						if admitted, err := s.RecordKindCensus(ctx, ev.ID, ev.Pubkey, ev.Kind, ev.CreatedAt); err != nil || !admitted {
							errs <- fmt.Errorf("census admitted=%v: %v", admitted, err)
							return
						}
					}
					errs <- nil
				}()
				first, second := <-errs, <-errs
				elapsed := time.Since(start)
				if first != nil || second != nil {
					t.Fatalf("stored and census workload failed: %v / %v", first, second)
				}
				var wal, stock int64
				if err := pool.QueryRow(ctx, `
					SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint,
					       sum(pg_total_relation_size(oid))::bigint
					FROM pg_class WHERE relnamespace=current_schema()::regnamespace
					  AND relkind='r' AND (relname LIKE 'historical_%' OR relname IN
					      ('kind_activity_daily','kind_author_daily','client_daily','client_author_daily',
					       'content_flags_daily','applied_stat_deltas','kind_census_events'))
				`, before).Scan(&wal, &stock); err != nil {
					t.Fatal(err)
				}
				var events, authors, shared, pending int
				if err := pool.QueryRow(ctx, `
					SELECT event_count, unique_authors, (SELECT count(*) FROM historical_effects),
					       (SELECT count(*) FROM historical_effects WHERE kind_applied_at IS NULL
					              OR (stored_at IS NOT NULL AND attribute_applied_at IS NULL))
					FROM kind_activity_daily WHERE day=$1::date AND kind=0
				`, day).Scan(&events, &authors, &shared, &pending); err != nil {
					t.Fatal(err)
				}
				wantShared := batch * 2
				if mode == "legacy" {
					wantShared = 0
				}
				if events != batch*2 || authors != 16 || shared != wantShared || pending != 0 {
					t.Fatalf("actual events=%d author-days=%d shared=%d pending=%d", events, authors, shared, pending)
				}
				t.Logf("%s 128+128 observations: elapsed=%v generated_wal=%d affected_allocation=%d", mode, elapsed, wal, stock)
			})
		}
	}
}
