package store

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

// Run against an idle disposable cluster. WAL positions are cluster-wide.
func BenchmarkCanonicalSightings(b *testing.B) {
	for _, workload := range []string{"new", "ordinary_duplicate", "cached_duplicate", "hot_cached_duplicate", "hot_ordinary_duplicate", "mixed", "sampled_mix"} {
		b.Run(workload, func(b *testing.B) {
			ctx := context.Background()
			pool := dbtest.SetupSchemaPool(b, ctx, dbtest.DatabaseURL(b, "storage-bench"), "storage_bench")
			if err := Migrate(ctx, pool, "storage-bench"); err != nil {
				b.Fatal(err)
			}
			store := NewPostgresStore(pool)
			at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
			const author = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			const relay = "wss://a.test"
			tags := [][]string{{"t", "storage-test"}, {"p", author}}
			event := func(id int) model.Event {
				return model.Event{
					ID: fmt.Sprintf("%064x", id), Pubkey: author, Kind: 1, Sig: "fixture",
					Content: "A sample note with words to index and rehydrate.", CreatedAt: at.Unix(),
					FirstSeenAt: at, InsertedAt: at, RawJSON: json.RawMessage(`{"kind":1}`),
				}
			}
			insert := func(event model.Event, url string, seenAt time.Time) {
				if err := store.InsertCanonicalEvent(ctx, event, tags, url, seenAt); err != nil {
					b.Error(err)
				}
			}
			gauge := func(query string) int64 {
				b.Helper()
				var value int64
				if err := pool.QueryRow(ctx, query).Scan(&value); err != nil {
					b.Fatal(err)
				}
				return value
			}
			seed := 128
			for i := 0; i < seed; i++ {
				insert(event(i), relay, at)
			}
			const wal = "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint"
			const alloc = "SELECT pg_total_relation_size('events') + pg_total_relation_size('event_relay_sightings') + pg_total_relation_size('event_relay_urls') + pg_total_relation_size('search_documents')"
			beforeAlloc, beforeWAL := gauge(alloc), gauge(wal)
			elapsed := make([]time.Duration, b.N)
			b.ResetTimer()
			run := func(i int) {
				start := time.Now()
				existing := event(i % seed)
				switch workload {
				case "new":
					insert(event(seed+i), relay, at)
				case "hot_ordinary_duplicate":
					insert(event(1), relay, at)
				case "ordinary_duplicate":
					insert(existing, relay, at)
				case "hot_cached_duplicate":
					if err := store.InsertEventRelayProvenance(ctx, event(1).ID, relay, at, author); err != nil {
						b.Error(err)
					}
				case "cached_duplicate":
					if err := store.InsertEventRelayProvenance(ctx, existing.ID, relay, at, author); err != nil {
						b.Fatal(err)
					}
				case "sampled_mix":
					// Sensitivity to the relative frequency of three intake outcomes.
					// Earlier sightings and relay transitions stay in the original mix.
					bucket := (i*37 + 11) % 100
					switch {
					case bucket < 33:
						insert(event(seed+i), relay, at)
					case bucket < 98:
						if err := store.InsertEventRelayProvenance(ctx, existing.ID, relay, at, author); err != nil {
							b.Fatal(err)
						}
					default:
						insert(existing, relay, at)
					}
				case "mixed":
					// Fixed synthetic mix, independent of production duplicate counts.
					switch i % 10 {
					case 0, 1, 2:
						insert(event(seed+i), relay, at)
					case 3, 4, 5, 6:
						if err := store.InsertEventRelayProvenance(ctx, existing.ID, relay, at, author); err != nil {
							b.Fatal(err)
						}
					case 7:
						insert(existing, relay, at)
					case 8:
						insert(existing, fmt.Sprintf("wss://relay-%d.test", i), at.Add(time.Hour))
					case 9:
						// Keep moving the recorded minimum earlier on each revisit.
						earlier := at.Add(-time.Duration(i+1) * time.Second)
						existing.FirstSeenAt = earlier
						insert(existing, relay, earlier)
					}
				}
				elapsed[i] = time.Since(start)
			}
			if workload == "hot_cached_duplicate" || workload == "hot_ordinary_duplicate" {
				var index atomic.Int64
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						run(int(index.Add(1) - 1))
					}
				})
			} else {
				for i := 0; i < b.N; i++ {
					run(i)
				}
			}

			b.StopTimer()
			sort.Slice(elapsed, func(i, j int) bool { return elapsed[i] < elapsed[j] })
			b.ReportMetric(float64(elapsed[(len(elapsed)-1)*95/100].Nanoseconds()), "p95-ns")
			b.ReportMetric(float64(elapsed[(len(elapsed)-1)*99/100].Nanoseconds()), "p99-ns")
			b.ReportMetric(float64(gauge(wal)-beforeWAL)/float64(b.N), "wal-B/op")
			b.ReportMetric(float64(gauge(alloc)-beforeAlloc)/float64(b.N), "allocated-B/op")
		})
	}
}
