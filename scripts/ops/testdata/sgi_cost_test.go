package runtime

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

// The test runs only through an overlay on an isolated PostgreSQL server.
// The simulated voter activates ordinary dirty tracking. Publication,
// retirement, real relay reads and certification are outside this fixture.
func TestIsolatedSGICost(t *testing.T) {
	url := os.Getenv("TEST_CRAWL_COST_DATABASE_URL")
	if url == "" {
		t.Fatal("requires isolated scratch socket")
	}
	sizes := []int{32, 33, 64, 65}
	trial := store.ContactCrawlFirstImportMaxTargets == 256
	if trial {
		sizes = []int{32, 64, 96, 128, 192, 256}
	}
	for _, size := range sizes {
		for _, swap := range []int{1, size} {
			if size > 128 && swap != 1 {
				continue
			}
			t.Run(fmt.Sprintf("%d-%d", size, swap), func(t *testing.T) {
				ctx := t.Context()
				must := func(err error) {
					t.Helper()
					if err != nil {
						t.Fatal(err)
					}
				}
				pool := dbtest.SetupSchemaPool(t, ctx, url, "sgi_cost")
				must(store.Migrate(ctx, pool, "sgi-cost"))
				must(derivation.EnsureRegisteredDerivations(ctx, pool))
				st, queue, handlers := store.NewPostgresStore(pool), jobs.NewQueue(pool), derivation.NewHandlers(pool)
				authority := store.LifecycleProposalRef{}
				raw, err := os.ReadFile("../../../docs/design/lifecycle/balanced-minimum-review.json")
				if err != nil {
					t.Fatal(err)
				}
				policy, err := config.ResolveLifecyclePolicy(raw)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := store.ProposeLifecyclePolicy(ctx, pool, policy, authority); err != nil {
					t.Fatal(err)
				}
				if _, err := pool.Exec(ctx, `ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only;
				    ALTER TABLE events ENABLE TRIGGER lifecycle_write_barrier;
				    ALTER TABLE event_relays ENABLE TRIGGER lifecycle_write_barrier;
				    ALTER TABLE contact_lists_latest ENABLE TRIGGER lifecycle_write_barrier;
				    ALTER TABLE follower_edges ENABLE TRIGGER lifecycle_write_barrier`); err != nil {
					t.Fatal(err)
				}
				if _, err := pool.Exec(ctx, `UPDATE lifecycle_policy_state SET active_generation=$1,active_digest=$2 WHERE singleton`, policy.Generation, policy.Digest); err != nil {
					t.Fatal(err)
				}
				active, err := st.OpenLiveLifecycle(ctx)
				if err != nil {
					t.Fatal(err)
				}

				authority = store.LifecycleProposalRef{Generation: policy.Generation, Digest: policy.Digest}
				ctx = lifecycle.WithServingGeneration(ctx, policy)
				now := time.Now().UTC()
				author := signedCrawlKey(7001)
				exec := func(sql string, args ...any) { _, err := pool.Exec(ctx, sql, args...); must(err) }
				exec("insert into contact_list_crawl (pubkey,hop) values ($1,0)", author)
				exec("insert into qualified_audience_voters values ($1)", author)
				exec("update qualified_audience_publication set phase='ready', expires_at=now()+interval '2 hours',generation=1,invalidated=false")
				exec("insert into qualified_audience_count_seal values (1)")
				prev := ""
				for i := range 2 {
					tags := make([][]string, 0, size)
					for j := range size {
						tags = append(tags, []string{"p", signedCrawlKey(uint64(8001 + j + i*swap))})
					}
					ev := signedCrawlEvent(t, 7001, now.Unix()-60+int64(i), tags)
					if i == 1 {
						exec("update contact_list_crawl set next_eligible_at=now() where pubkey=$1", author)
						exec("delete from qualified_audience_dirty_targets")
					}
					var lsn string
					var before, after int64
					bytes := func() int64 {
						var b int64
						must(pool.QueryRow(ctx, "select coalesce(sum(pg_total_relation_size(oid)),0)::bigint from pg_class where relnamespace=current_schema()::regnamespace and relkind='r'").Scan(&b))
						return b
					}
					before = bytes()
					must(pool.QueryRow(ctx, "select pg_current_wal_insert_lsn()::text").Scan(&lsn))
					start := time.Now()
					var entries []store.ContactListCrawlEntry
					if i == 0 {
						entries, err = active.ClaimContactListFirstImport(ctx, author, time.Minute)
					} else {
						entries, err = active.ClaimContactListRefresh(ctx, author, prev, time.Minute)
					}
					must(err)
					if len(entries) != 1 {
						t.Fatal("claim", i)
					}
					p := jobs.ContactCrawlImportPayload{
						LifecycleGeneration: authority.Generation, LifecycleDigest: authority.Digest,
						Event: ev.RawJSON, Relay: "wss://sample.example",
						ObservedAt: start, ValidUntil: start.Add(10 * time.Second),
						Author: author, ClaimToken: entries[0].Token, Cooldown: time.Hour,
					}
					fence := func(ctx context.Context, tx pgx.Tx) error {
						if err := store.FenceContactCrawl(ctx, tx, authority); err != nil {
							return err
						}
						return store.LockContactCrawlFirstImportTx(ctx, tx, entries[0])
					}
					if i == 0 {
						p.PermitProcess = strings.Repeat("a", 32)
						p.MaxWALBytes = 512 << 20
						must(queue.EnqueueContactCrawlImportFenced(ctx, p, fence))
					} else {
						grant := jobs.ContactCrawlRefreshGrant{
							Process: strings.Repeat("b", 32), Author: author,
							PredecessorEventID: prev, CandidateEventID: ev.ID,
							ExpiresAt: p.ValidUntil, MaxWALBytes: 512 << 20, RetirementWALBytes: 32 << 20,
						}
						must(queue.EnqueueContactCrawlRefreshFenced(ctx, p, grant, fence))
					}
					work, err := queue.ClaimAvailableForPool(ctx, "fixture", jobs.WorkerPoolBackfill, 1)
					must(err)
					if len(work) != 1 {
						t.Fatal("missing job")
					}
					must(processContactCrawlImport(ctx, st, handlers, work[0]))
					must(queue.CompleteJob(ctx, work[0].ID, "fixture"))
					elapsed := time.Since(start)
					var wal int64
					must(pool.QueryRow(ctx, "select pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint", lsn).Scan(&wal))
					after = bytes()
					var edges, gains, losses, dirty, receipts, prior, counters int
					var winner bool
					must(pool.QueryRow(ctx, `select (select count(*) from follower_edges where follower_pubkey=$1 and source_event_id=$2),
                      (select count(*) from follower_gain_events where follower_pubkey=$1),
                      (select count(*) from follower_loss_events where follower_pubkey=$1),
                      (select count(*) from qualified_audience_dirty_targets),
                      (select count(*) from replaceable_event_purge where event_id=$3 and crawl_retire_wal_bytes is not null),
                      exists(select from contact_lists_latest where pubkey=$1 and event_id=$2),
                      (select count(*) from events where id=$3),
                      (select coalesce(sum(follower_count),0)::int from profile_public_stats)`, author, ev.ID, prev).Scan(&edges, &gains, &losses, &dirty, &receipts, &winner, &prior, &counters))
					t.Logf("MEASURE size=%d swap=%d refresh=%d raw=%d WAL=%d alloc=%d ms=%d edges=%d gains=%d losses=%d dirty=%d custody=%d counters=%d", size, swap, i, len(ev.RawJSON), wal, after-before, elapsed.Milliseconds(), edges, gains, losses, dirty, receipts, counters)
					if i == 1 && !trial && size > 32 {
						var settled bool
						must(pool.QueryRow(ctx, "select exists(select from contact_lists_latest where pubkey=$1 and event_id=$2) and not exists(select from events where id=$3)", author, prev, ev.ID).Scan(&settled))
						if !settled || edges != 0 || gains != 0 || losses != 0 || dirty != 0 || receipts != 0 || prior != 1 || counters != size {
							t.Fatal("failed deferral")
						}
						return
					}
					// Even with a bigger edge allowance the cold author must fit
					// the unchanged 256-row profile rebuild budget.
					if i == 0 && (size == 65 || size == 256) {
						var accepted bool
						must(pool.QueryRow(ctx, "select exists(select from events where id=$1)", ev.ID).Scan(&accepted))
						if accepted || winner || edges+gains+losses+counters+dirty+receipts != 0 {
							t.Fatal("over-budget winner was applied")
						}
						return
					}
					if !winner || dirty != size+i*swap || edges != size || gains != i*swap || losses != i*swap || receipts != i || prior != i || counters != size {
						t.Fatal("inconsistent signed import")
					}
					prev = ev.ID
					if size > 128 {
						return
					}
				}
			})
		}
	}
}
