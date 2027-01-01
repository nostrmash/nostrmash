package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestContactCrawlImportCommitsOnlyBoundedFirstLists(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "contact crawl admission"), "crawl_admission")
	if err := store.Migrate(ctx, pool, "crawl-admission"); err != nil {
		t.Fatal(err)
	}
	if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
		t.Fatal(err)
	}
	st, queue, handlers := store.NewPostgresStore(pool), jobs.NewQueue(pool), derivation.NewHandlers(pool)
	// Even another untouched, due author must remain untouched. The
	// permit names one author and a rejected claim cannot pick a substitute.
	if _, err := pool.Exec(ctx, `
		INSERT INTO contact_list_crawl (pubkey, hop, next_eligible_at, found_list)
		VALUES (repeat('f',64), 0, now() - interval '1 day', NULL)
	`); err != nil {
		t.Fatal(err)
	}

	if claimed, err := st.ClaimContactListFirstImport(ctx, strings.Repeat("e", 64), time.Minute); err != nil || len(claimed) != 0 {
		t.Fatalf("unavailable named author had a substitute: %v, %v", claimed, err)
	}
	t.Cleanup(func() {
		var attempts int
		if err := pool.QueryRow(context.Background(), `SELECT attempts FROM contact_list_crawl WHERE pubkey = repeat('f',64)`).Scan(&attempts); err != nil || attempts != 0 {
			t.Errorf("different due author claimed: attempts=%d err=%v", attempts, err)
		}
	})

	permitProcess := strings.Repeat("a", 32)
	// Other schemas share this server's WAL position during the race suite.
	// Keep the graph/canonical tests independent of their writes. The explicit
	// WAL brake case sets a tiny budget, and the isolated benchmark retains
	// the finite per-attempt workload budget.
	const fixtureWAL = (1 << 63) - 1
	stageWithPermit := func(t *testing.T, event model.Event, maxWAL int64, process string, refresh bool) (jobs.ContactCrawlImportPayload, jobs.Job) {
		t.Helper()
		if _, err := pool.Exec(ctx, `INSERT INTO contact_list_crawl (pubkey, hop) VALUES ($1, 0)
			ON CONFLICT (pubkey) DO UPDATE SET next_eligible_at = now(), found_list = false, lease_token = NULL, lease_until = NULL`, event.Pubkey); err != nil {
			t.Fatal(err)
		}
		var predecessor string
		var claimed []store.ContactListCrawlEntry
		var err error
		if refresh {
			if err := pool.QueryRow(ctx, "SELECT event_id FROM contact_lists_latest WHERE pubkey=$1", event.Pubkey).Scan(&predecessor); err != nil {
				t.Fatal(err)
			}
			claimed, err = st.ClaimContactListRefresh(ctx, event.Pubkey, predecessor, time.Minute)
		} else {
			claimed, err = st.ClaimContactListFirstImport(ctx, event.Pubkey, time.Minute)
		}
		if err != nil || len(claimed) != 1 || claimed[0].Pubkey != event.Pubkey {
			t.Fatalf("claim entry = %+v, %v", claimed, err)
		}
		now := time.Now().UTC()
		input := jobs.ContactCrawlImportPayload{
			Event: event.RawJSON, Relay: "wss://sample.example", ObservedAt: now,
			ValidUntil: now.Add(10 * time.Second), Author: claimed[0].Pubkey,
			ClaimToken: claimed[0].Token, Cooldown: time.Hour,
		}
		if refresh {
			grant := jobs.ContactCrawlRefreshGrant{
				Process: process, Author: event.Pubkey, PredecessorEventID: predecessor, CandidateEventID: event.ID,
				ExpiresAt: input.ValidUntil, MaxWALBytes: maxWAL, RetirementWALBytes: 32 << 20,
			}
			if err := queue.EnqueueContactCrawlRefresh(ctx, input, grant); err != nil {
				t.Fatal(err)
			}
			if err := jobs.NewQueue(pool).EnqueueContactCrawlRefresh(ctx, input, grant); !errors.Is(err, jobs.ErrContactCrawlImportOccupied) {
				t.Fatalf("second queue connection exceeded single durable slot: %v", err)
			}
		} else {
			input.PermitProcess, input.MaxWALBytes = process, maxWAL
			if err := queue.EnqueueContactCrawlImport(ctx, input); err != nil {
				t.Fatal(err)
			}
			if err := jobs.NewQueue(pool).EnqueueContactCrawlImport(ctx, input); !errors.Is(err, jobs.ErrContactCrawlImportOccupied) {
				t.Fatalf("second queue connection exceeded single durable slot: %v", err)
			}
		}
		work, err := queue.ClaimAvailableForPool(ctx, "crawl-worker", jobs.WorkerPoolBackfill, 1)
		if err != nil || len(work) != 1 {
			t.Fatalf("claim backfill job = %+v, %v", work, err)
		}
		t.Cleanup(func() {
			if _, err := pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1`, work[0].ID); err != nil {
				t.Error(err)
			}
			if _, err := pool.Exec(ctx, `DELETE FROM contact_list_crawl WHERE pubkey = $1`, event.Pubkey); err != nil {
				t.Error(err)
			}
		})
		return input, work[0]
	}
	stageWithBudget := func(t *testing.T, event model.Event, maxWAL int64, refresh bool) (jobs.ContactCrawlImportPayload, jobs.Job) {
		t.Helper()
		return stageWithPermit(t, event, maxWAL, permitProcess, refresh)
	}
	stage := func(t *testing.T, event model.Event) (jobs.ContactCrawlImportPayload, jobs.Job) {
		t.Helper()
		return stageWithBudget(t, event, fixtureWAL, false)
	}
	checkCanonical := func(t *testing.T, event model.Event, want bool, wantEdges int) {
		t.Helper()
		var accepted, current, marked bool
		var edges, delayed, gains int
		err := pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM events WHERE id = $1),
			       EXISTS (SELECT 1 FROM contact_lists_latest WHERE event_id = $1),
			       EXISTS (SELECT 1 FROM contact_list_crawl WHERE pubkey = $2 AND lease_token IS NULL AND found_list),
			       (SELECT count(*) FROM follower_edges WHERE source_event_id = $1),
			       (SELECT count(*) FROM jobs WHERE job_type = 'derive_event_bundle' AND payload->>'event_id' = $1),
			       (SELECT count(*) FROM follower_gain_events WHERE source_event_id = $1)
		`, event.ID, event.Pubkey).Scan(&accepted, &current, &marked, &edges, &delayed, &gains)
		if err != nil || accepted != want || current != want || marked != want || edges != wantEdges || delayed != 0 || gains != 0 {
			var reason string
			readErr := pool.QueryRow(ctx, `SELECT coalesce(last_error,'') FROM contact_list_crawl WHERE pubkey=$1`, event.Pubkey).Scan(&reason)
			t.Fatalf("event=%v current=%v marked=%v edges=%d delayed=%d gains=%d err=%v settlement=%q settlement_read_error=%v",
				accepted, current, marked, edges, delayed, gains, err, reason, readErr)
		}
	}
	finish := func(t *testing.T, work jobs.Job) {
		t.Helper()
		if err := queue.CompleteJob(ctx, work.ID, "crawl-worker"); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("commits normalized targets and no asynchronous mutations", func(t *testing.T) {
		author := signedCrawlKey(1)
		target := strings.Repeat("b", 64)
		tags := [][]string{{"p", target}, {"p", target}, {"p", author}, {"p", "invalid"}}
		event := signedCrawlEvent(t, 1, 100, tags)
		_, work := stage(t, event)
		checkCanonical(t, event, false, 0)
		if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
			t.Fatal(err)
		}
		checkCanonical(t, event, true, 1)
		var count, pending, notices int
		err := pool.QueryRow(ctx, `
			SELECT (SELECT follower_count FROM profile_public_stats WHERE pubkey = $1),
			       (SELECT count(*) FROM pending_profile_stats_recomputes WHERE pubkey IN ($1, $2)),
			       (SELECT count(*) FROM primal_notifications WHERE pubkey = $1)
		`, target, author).Scan(&count, &pending, &notices)
		if err != nil || count != 1 || pending != 0 || notices != 0 {
			t.Fatalf("stats counter=%d delayed=%d notices=%d err=%v", count, pending, notices, err)
		}
		// A repeated worker execution after canonical commit must not
		// increment counters again or accept any additional work.
		if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
			t.Fatal(err)
		}
		checkCanonical(t, event, true, 1)
		finish(t, work)
	})
	t.Run("accepts bounded large and empty first lists", func(t *testing.T) {
		for _, size := range []int{64, 65, 166, 547, 1000, 3500, 5000, 15000, 0} {
			tags := make([][]string, 0, size)
			for i := range size {
				tags = append(tags, []string{"p", fmt.Sprintf("%064x", i+1000)})
			}
			event := signedCrawlEvent(t, uint64(size+2), 110, tags)
			if size >= 5000 {
				receiveContactFixture(t, st, event)
			}
			started := time.Now()
			_, work := stageWithBudget(t, event, 512<<20, false)
			if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
				t.Fatal(err)
			}
			checkCanonical(t, event, true, size)
			var wal int64
			if err := pool.QueryRow(ctx, `SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),(payload->>'wal_start_lsn')::pg_lsn)::bigint FROM jobs WHERE id=$1`, work.ID).Scan(&wal); err != nil {
				t.Fatal(err)
			}
			if size >= 5000 {
				checkContactResponse(t, st, event)
			}
			t.Logf("first targets=%d bytes=%d elapsed=%v cluster_wal=%d", size, len(event.RawJSON), time.Since(started), wal)
			finish(t, work)
		}
	})
	t.Run("large histories use existing follower counter baselines", func(t *testing.T) {
		author := signedCrawlKey(12)
		mediumHub := strings.Repeat("8", 64)
		largeHub := strings.Repeat("9", 64)
		newTarget := strings.Repeat("e", 64)
		if _, err := pool.Exec(ctx, `
			INSERT INTO events (id, pubkey, kind, created_at, sig, content, raw_json)
			SELECT 'crawl-history-note-' || n, $1, 1, n, '', '', '{}'::jsonb
			FROM generate_series(1, 10000) n
		`, author); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO follower_gain_events (followed_pubkey, follower_pubkey, gained_at)
			SELECT $1, 'crawl-history-gain-' || n, 10 FROM generate_series(1, 300) n
		`, largeHub); err != nil {
			t.Fatal(err)
		}
		// Shape the existing, locally indexed graph independently of the
		// small first list. Each of the 52,000 incoming edges has a distinct
		// author and canonical source row.
		if _, err := pool.Exec(ctx, `
			WITH accepted AS (
				INSERT INTO events (id, pubkey, kind, created_at, sig, content, raw_json)
				SELECT 'crawl-hub-list-' || n, lpad(to_hex(n + 50000), 64, '0'), 3, n, '', '', '{}'::jsonb
				FROM generate_series(1, 52000) n
				RETURNING id, pubkey, created_at
			)
			INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at, derivation_version)
			SELECT CASE WHEN created_at <= 10000 THEN $1 ELSE $2 END, pubkey, id, created_at, $3 FROM accepted
		`, mediumHub, largeHub, derivation.FollowerEdgesVersion); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO profile_public_stats (pubkey, note_count, follower_count, derivation_version)
			VALUES ($1, 10000, 0, $4), ($2, 0, 10000, $4), ($3, 0, 42000, $4)
		`, author, mediumHub, largeHub, derivation.ProfilePublicStatsVersion); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO trust_pubkeys_latest (pubkey, min_hops) VALUES ($1, 1)
		`, author); err != nil {
			t.Fatal(err)
		}
		markedAt := time.Now().UTC().Truncate(time.Microsecond)
		if _, err := pool.Exec(ctx, `
			INSERT INTO pending_profile_stats_recomputes (pubkey, marked_at) VALUES ($1, $2)
		`, largeHub, markedAt); err != nil {
			t.Fatal(err)
		}
		tags := [][]string{{"p", mediumHub}, {"p", largeHub}, {"p", newTarget}}
		event := signedCrawlEvent(t, 12, 400, tags)
		input, work := stage(t, event)
		walPosition := func() string {
			t.Helper()
			var position string
			if err := pool.QueryRow(ctx, `SELECT pg_current_wal_insert_lsn()::text`).Scan(&position); err != nil {
				t.Fatal(err)
			}
			return position
		}
		logWAL := func(outcome string, before string, started time.Time) {
			t.Helper()
			elapsed := time.Since(started)
			var walBytes int64
			if err := pool.QueryRow(ctx, `
				SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint
			`, before).Scan(&walBytes); err != nil {
				t.Fatal(err)
			}
			t.Logf("bounded established-profile %s: %s, %d cluster WAL bytes", outcome, elapsed, walBytes)
		}

		// Write the same bounded projections, then abort before commit.
		// Replaying a dead reservation requires a fresh process-bound permit.
		var staged jobs.ContactCrawlImportPayload
		if err := json.Unmarshal(work.Payload, &staged); err != nil {
			t.Fatal(err)
		}
		var plan derivation.ContactCrawlProfileStatsPlan
		simulated := errors.New("stop after established-profile projection")
		walStart, started := walPosition(), time.Now()
		persisted, err := st.InsertCrawledContactList(ctx, work, event, tags, input.Relay,
			store.ContactCrawlImportWork{
				MaxWALBytes: fixtureWAL,
				WALStartLSN: staged.WALStartLSN,
				Preflight: func(ctx context.Context, tx pgx.Tx, _ []string) error {
					var err error
					plan, err = handlers.CheckContactCrawlFirstImportTx(ctx, tx, event, tags)
					return err
				},
				Project: func(ctx context.Context, tx pgx.Tx, _ string, _ []string) error {
					if err := handlers.DeriveContactCrawlFirstImportTx(ctx, tx, event, tags, plan); err != nil {
						return err
					}
					return simulated
				},
			})
		if persisted || !errors.Is(err, simulated) {
			t.Fatalf("rolled-back publication returned %v, %v", persisted, err)
		}
		if _, err := queue.FailJob(ctx, work.ID, "crawl-worker", simulated.Error(), 0); err != nil {
			t.Fatal(err)
		}
		logWAL("abort and terminal settlement", walStart, started)
		checkCanonical(t, event, false, 0)
		if err := queue.CheckContactCrawlImportSlot(ctx, permitProcess); !errors.Is(err, jobs.ErrContactCrawlImportHalted) {
			t.Fatalf("old grant can retry failed work: %v", err)
		}

		walStart, started = walPosition(), time.Now()
		_, work = stageWithPermit(t, event, fixtureWAL, strings.Repeat("b", 32), false)
		if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
			t.Fatal(err)
		}
		finish(t, work)
		logWAL("fresh-permit retry and success", walStart, started)
		checkCanonical(t, event, true, 3)
		var following, notes, existingMedium, existingLarge, newFollowers, trustedFollowers, unexpectedRepairs, unexpectedNotices int
		var markedUnchanged bool
		err = pool.QueryRow(ctx, `
			SELECT a.following_count, a.note_count, m.follower_count, l.follower_count, n.follower_count,
			       m.trusted_follower_count + l.trusted_follower_count + n.trusted_follower_count,
			       (SELECT count(*) FROM pending_profile_stats_recomputes WHERE pubkey IN ($1, $2, $4)),
			       (SELECT count(*) FROM primal_notifications WHERE pubkey IN ($2, $3, $4)),
			       EXISTS (SELECT 1 FROM pending_profile_stats_recomputes
			               WHERE pubkey = $3 AND marked_at = $5 AND NOT requires_public_stats)
			FROM profile_public_stats a, profile_public_stats m, profile_public_stats l, profile_public_stats n
			WHERE a.pubkey = $1 AND m.pubkey = $2 AND l.pubkey = $3 AND n.pubkey = $4
		`, author, mediumHub, largeHub, newTarget, markedAt).Scan(&following, &notes, &existingMedium, &existingLarge, &newFollowers, &trustedFollowers, &unexpectedRepairs, &unexpectedNotices, &markedUnchanged)
		if err != nil || following != 3 || notes != 10000 || existingMedium != 10001 || existingLarge != 42001 ||
			newFollowers != 1 || trustedFollowers != 3 || unexpectedRepairs != 0 || unexpectedNotices != 0 || !markedUnchanged {
			t.Fatalf("following=%d notes=%d medium=%d large=%d new=%d trusted=%d repairs=%d notices=%d preserved=%v: %v",
				following, notes, existingMedium, existingLarge, newFollowers, trustedFollowers, unexpectedRepairs, unexpectedNotices, markedUnchanged, err)
		}
	})
	t.Run("repairs an inconsistent small baseline within the reservation", func(t *testing.T) {
		target := strings.Repeat("3", 64)
		_, err := pool.Exec(ctx, `
			INSERT INTO profile_public_stats (pubkey, follower_count, derivation_version)
			VALUES ($1, 5, $2)
		`, target, derivation.ProfilePublicStatsVersion)
		if err != nil {
			t.Fatal(err)
		}
		event := signedCrawlEvent(t, 13, 410, [][]string{{"p", target}})
		_, work := stage(t, event)
		if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
			t.Fatal(err)
		}
		checkCanonical(t, event, true, 1)
		var count, queued int
		err = pool.QueryRow(ctx, `
			SELECT follower_count, (SELECT count(*) FROM pending_profile_stats_recomputes WHERE pubkey = $1)
			FROM profile_public_stats WHERE pubkey = $1
		`, target).Scan(&count, &queued)
		if err != nil || count != 1 || queued != 0 {
			t.Fatalf("repaired follower count=%d pending=%d err=%v", count, queued, err)
		}
		finish(t, work)
	})
	t.Run("defers a hub without a usable baseline", func(t *testing.T) {
		target := strings.Repeat("f", 64)
		if _, err := pool.Exec(ctx, `
			INSERT INTO follower_gain_events (followed_pubkey, follower_pubkey, gained_at)
			SELECT $1, format('seed-%s', n), 10 FROM generate_series(1, 257) n
		`, target); err != nil {
			t.Fatal(err)
		}
		for _, fixture := range []struct {
			name  string
			setup string
		}{
			{name: "missing"},
			{name: "inconsistent", setup: `
				INSERT INTO profile_public_stats (pubkey, follower_count, derivation_version) VALUES ($1, 1, $2)
			`},
			{name: "pending repair", setup: `
				WITH fixed AS (
					UPDATE profile_public_stats SET follower_count = 0, derivation_version = $2 WHERE pubkey = $1
				)
				INSERT INTO pending_profile_stats_recomputes (pubkey, requires_public_stats) VALUES ($1, true) ON CONFLICT(pubkey) DO NOTHING
			`},
		} {
			t.Run(fixture.name, func(t *testing.T) {
				if fixture.setup != "" {
					if _, err := pool.Exec(ctx, fixture.setup, target, derivation.ProfilePublicStatsVersion); err != nil {
						t.Fatal(err)
					}
				}
				event := signedCrawlEvent(t, 9, 161, [][]string{{"p", target}})
				_, work := stage(t, event)
				if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
					t.Fatal(err)
				}
				var deferred bool
				if err := pool.QueryRow(ctx, `SELECT last_error='history_budget' AND next_eligible_at>now()+interval '20 minutes'
                AND EXISTS(SELECT FROM pending_profile_stats_recomputes WHERE pubkey=$2 AND requires_public_stats)
                FROM contact_list_crawl WHERE pubkey=$1`, event.Pubkey, target).Scan(&deferred); err != nil || !deferred {
					t.Fatalf("missing repair or deferral %v", err)
				}
				checkCanonical(t, event, false, 0)
				finish(t, work)
			})
		}
	})

	t.Run("prior canonical event wins the admission race", func(t *testing.T) {
		event := signedCrawlEvent(t, 3, 150, [][]string{{"p", strings.Repeat("c", 64)}})
		_, work := stage(t, event)
		tags := make([][]string, 0, 1000)
		for i := range 1000 {
			tags = append(tags, []string{"p", fmt.Sprintf("%064x", i+2000)})
		}
		live := signedCrawlEvent(t, 3, 149, tags)
		if err := st.InsertCanonicalEvent(ctx, live, tags, "wss://live.example", time.Now()); err != nil {
			t.Fatal(err)
		}
		if err := handlers.DeriveEventBundle(ctx, live.ID); err != nil {
			t.Fatal(err)
		}
		if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
			t.Fatal(err)
		}
		checkCanonical(t, event, false, 0)
		var preserved int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM follower_edges WHERE source_event_id = $1`, live.ID).Scan(&preserved); err != nil || preserved != len(tags) {
			t.Fatalf("live predecessor edges = %d, %v", preserved, err)
		}
		finish(t, work)
	})
	t.Run("deletion and prior unresolved references defer", func(t *testing.T) {
		event := signedCrawlEvent(t, 4, 150, [][]string{{"p", strings.Repeat("d", 64)}})
		_, work := stage(t, event)
		if _, err := pool.Exec(ctx, `
			INSERT INTO events (id, pubkey, kind, created_at, sig, content, raw_json)
			SELECT 'reply-' || n, $1, 1, 155, 'sig', '', '{}'::jsonb
			FROM generate_series(1, 1000) n
		`, event.Pubkey); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO unresolved_thread_references (source_event_id, missing_event_id, relation, derivation_version)
			SELECT 'reply-' || n, $1, 'reply', 1 FROM generate_series(1, 1000) n
		`, event.ID); err != nil {
			t.Fatal(err)
		}
		if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
			t.Fatal(err)
		}
		checkCanonical(t, event, false, 0)
		var repairs int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE job_type = $1`, jobs.JobTypeUpdateThreadProjection).Scan(&repairs); err != nil || repairs != 0 {
			t.Fatalf("unexpected thread repairs = %d, %v", repairs, err)
		}
		finish(t, work)

		deleted := signedCrawlEvent(t, 5, 151, nil)
		_, work = stage(t, deleted)
		if _, err := pool.Exec(ctx, `
			INSERT INTO events (id, pubkey, kind, created_at, sig, content, raw_json)
			VALUES ('tombstone', $1, 5, 152, 'sig', '', '{}'::jsonb)
		`, deleted.Pubkey); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO deletion_events (event_id, deleter_pubkey, target_event_id, created_at, derivation_version)
			VALUES ('tombstone', $1, $2, 152, 1)
		`, deleted.Pubkey, deleted.ID); err != nil {
			t.Fatal(err)
		}
		if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
			t.Fatal(err)
		}
		checkCanonical(t, deleted, false, 0)
		finish(t, work)
	})
	for _, tc := range []struct {
		name, setup, cleanup string
		seed                 uint64
	}{
		{"statement_timeout", "SELECT 1;", "SELECT 1;", 6201},
		{"transaction_timeout", `CREATE TRIGGER hold_event BEFORE INSERT ON events FOR EACH ROW EXECUTE FUNCTION hold_projection();
 CREATE TRIGGER hold_head BEFORE INSERT ON contact_lists_latest FOR EACH ROW EXECUTE FUNCTION hold_projection();
 CREATE OR REPLACE FUNCTION hold_projection() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(1.5); RETURN NEW; END $$;`,
			"DROP TRIGGER hold_event ON events; DROP TRIGGER hold_head ON contact_lists_latest;", 6203},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := pool.Exec(ctx, `CREATE FUNCTION hold_projection() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN PERFORM pg_sleep(3); RETURN NEW; END $$;
 CREATE TRIGGER hold_projection BEFORE INSERT ON follower_edges FOR EACH ROW EXECUTE FUNCTION hold_projection();`+tc.setup); err != nil {
				t.Fatal(err)
			}
			event := signedCrawlEvent(t, tc.seed, 161, [][]string{{"p", strings.Repeat("e", 64)}})
			input, work := stage(t, event)
			if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
				t.Fatal(err)
			}
			checkCanonical(t, event, false, 0)
			var released bool
			if err := pool.QueryRow(ctx, `SELECT lease_token IS NULL AND last_error IN ('database_pressure','execution_timeout') AND next_eligible_at>now() FROM contact_list_crawl WHERE pubkey=$1`, input.Author).Scan(&released); err != nil || !released {
				t.Fatalf("timeout still owns work %t %v", released, err)
			}
			if err := queue.CompleteJob(ctx, work.ID, "crawl-worker"); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, tc.cleanup+"DROP TRIGGER hold_projection ON follower_edges; DROP FUNCTION hold_projection()"); err != nil {
				t.Fatal(err)
			}
			if err := queue.CheckContactCrawlImportSlot(ctx, input.PermitProcess); err != nil {
				t.Fatal(err)
			}
			next := signedCrawlEvent(t, tc.seed+1, 162, [][]string{{"p", strings.Repeat("e", 64)}})
			_, retry := stage(t, next)
			if err := processContactCrawlImport(ctx, st, handlers, retry); err != nil {
				t.Fatal(err)
			}
			checkCanonical(t, next, true, 1)
			if err := queue.CompleteJob(ctx, retry.ID, "crawl-worker"); err != nil {
				t.Fatal(err)
			}
		})
	}
	t.Run("rollback burns the attempt before a new permit", func(t *testing.T) {
		tags := [][]string{{"p", strings.Repeat("e", 64)}}
		event := signedCrawlEvent(t, 8, 159, tags)
		input, claim := stage(t, event)
		var stageWAL jobs.ContactCrawlImportPayload
		if err := json.Unmarshal(claim.Payload, &stageWAL); err != nil {
			t.Fatal(err)
		}
		simulated := errors.New("stop after projection")
		var plan derivation.ContactCrawlProfileStatsPlan
		persisted, err := st.InsertCrawledContactList(ctx, claim, event, tags, "wss://sample.example",
			store.ContactCrawlImportWork{
				MaxWALBytes: fixtureWAL,
				WALStartLSN: stageWAL.WALStartLSN,
				Preflight: func(ctx context.Context, tx pgx.Tx, _ []string) error {
					var err error
					plan, err = handlers.CheckContactCrawlFirstImportTx(ctx, tx, event, tags)
					return err
				},
				Project: func(ctx context.Context, tx pgx.Tx, _ string, _ []string) error {
					if err := handlers.DeriveContactCrawlFirstImportTx(ctx, tx, event, tags, plan); err != nil {
						return err
					}
					return simulated
				},
			})
		if persisted || !errors.Is(err, simulated) {
			t.Fatalf("rolled-back publication returned %v, %v", persisted, err)
		}
		checkCanonical(t, event, false, 0)
		if _, err := queue.RecoverStaleRunningJobs(ctx, jobs.WorkerPoolBackfill, time.Now().Add(time.Second), 1); err != nil {
			t.Fatal(err)
		}
		if err := queue.CheckContactCrawlImportSlot(ctx, input.PermitProcess); !errors.Is(err, jobs.ErrContactCrawlImportHalted) {
			t.Fatalf("old permit was not stopped: %v", err)
		}
		if err := queue.EnqueueContactCrawlImport(ctx, input); !errors.Is(err, jobs.ErrContactCrawlImportOccupied) {
			t.Fatalf("old permit reserved another attempt: %v", err)
		}
		input.PermitProcess = strings.Repeat("b", 32)
		if err := queue.EnqueueContactCrawlImport(ctx, input); err != nil {
			t.Fatal(err)
		}
		work, err := queue.ClaimAvailableForPool(ctx, "restarted-worker", jobs.WorkerPoolBackfill, 1)
		if err != nil || len(work) != 1 {
			t.Fatalf("claim restarted worker = %+v, %v", work, err)
		}
		if err := processContactCrawlImport(ctx, st, handlers, claim); err != nil {
			t.Fatal(err)
		}
		checkCanonical(t, event, false, 0)
		if err := processContactCrawlImport(ctx, st, handlers, work[0]); err != nil {
			t.Fatal(err)
		}
		checkCanonical(t, event, true, 1)
		if err := queue.CompleteJob(ctx, work[0].ID, "restarted-worker"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("WAL brake rolls back and holds further work", func(t *testing.T) {
		event := signedCrawlEvent(t, 10, 161, [][]string{{"p", strings.Repeat("a", 64)}})
		input, work := stageWithBudget(t, event, 1, false)
		err := processContactCrawlImport(ctx, st, handlers, work)
		if !errors.Is(err, store.ErrContactCrawlWALBudget) {
			t.Fatalf("WAL brake returned %v", err)
		}
		checkCanonical(t, event, false, 0)
		if _, err := queue.FailJob(ctx, work.ID, "crawl-worker", err.Error(), 0); err != nil {
			t.Fatal(err)
		}
		if err := queue.CheckContactCrawlImportSlot(ctx, input.PermitProcess); !errors.Is(err, jobs.ErrContactCrawlImportHalted) {
			t.Fatalf("first-import WAL failure did not stop the permit: %v", err)
		}
	})

	t.Run("refresh verifies and replaces a small predecessor", func(t *testing.T) {
		old, kept, added := strings.Repeat("3", 64), strings.Repeat("4", 64), strings.Repeat("5", 64)
		now := time.Now().UTC().Unix()
		first := signedCrawlEvent(t, 11, now-60, [][]string{{"p", old}, {"p", kept}})
		_, work := stage(t, first)
		if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
			t.Fatal(err)
		}
		finish(t, work)
		next := signedCrawlEvent(t, 11, now, [][]string{{"p", kept}, {"p", added}})
		_, work = stageWithBudget(t, next, fixtureWAL, true)
		if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
			t.Fatal(err)
		}
		finish(t, work)
		expireFixtureGrant := func(work jobs.Job) {
			t.Helper()
			// Advance only this disposable terminal row between approved
			// attempts. The worker preserves a live grant's occupied slot.
			if _, err := pool.Exec(ctx, `
				UPDATE jobs SET payload=jsonb_set(payload,'{refresh_grant,expires_at}',to_jsonb(now()-interval '1 second'))
				WHERE id=$1 AND status='succeeded'
			`, work.ID); err != nil {
				t.Fatal(err)
			}
		}
		expireFixtureGrant(work)
		var winner string
		var retained, gains, losses, notifications int
		err := pool.QueryRow(ctx, `
			SELECT
			    (SELECT event_id FROM contact_lists_latest WHERE pubkey = $1),
			    (SELECT count(*) FROM follower_edges WHERE follower_pubkey = $1 AND source_event_id = $2),
			    (SELECT count(*) FROM follower_gain_events WHERE follower_pubkey = $1 AND followed_pubkey = $3 AND source_event_id = $2),
			    (SELECT count(*) FROM follower_loss_events WHERE follower_pubkey = $1 AND followed_pubkey = $4),
			    (SELECT cnt FROM primal_notification_counts WHERE pubkey = $3 AND type = 1)
		`, first.Pubkey, next.ID, added, old).Scan(&winner, &retained, &gains, &losses, &notifications)
		if err != nil || winner != next.ID || retained != 2 || gains != 1 || losses != 1 || notifications != 1 {
			t.Fatalf("refresh winner=%q edges=%d gains=%d losses=%d notifications=%d error=%v",
				winner, retained, gains, losses, notifications, err)
		}

		_, work = stageWithBudget(t, next, fixtureWAL, true)
		if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
			t.Fatal(err)
		}
		var current bool
		err = pool.QueryRow(ctx, `SELECT found_list FROM contact_list_crawl WHERE pubkey = $1`, first.Pubkey).Scan(&current)
		if err != nil || !current {
			t.Fatalf("identical winner did not settle the check: %v %v", current, err)
		}
		finish(t, work)

		expireFixtureGrant(work)

		// A returned winner retains its original scoped retirement debt.
		if _, err := pool.Exec(ctx, `INSERT INTO replaceable_event_purge(event_id,created_at,crawl_retire_wal_bytes,crawl_retire_reserved_at)
         VALUES($1,$2,$3,now())`, next.ID, now, jobs.ContactCrawlRetirementWAL); err != nil {
			t.Fatal(err)
		}
		third := signedCrawlEvent(t, 11, now+1, [][]string{{"p", added}})
		_, work = stageWithBudget(t, third, fixtureWAL, true)
		if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
			t.Fatal(err)
		}
		checkCanonical(t, third, false, 0)
		finish(t, work)
		expireFixtureGrant(work)
		// Clear only the synthetic debt for the independent corruption fixture.
		if _, err := pool.Exec(ctx, `UPDATE replaceable_event_purge SET crawl_retire_wal_bytes=NULL,crawl_retire_reserved_at=NULL WHERE event_id=$1`, next.ID); err != nil {
			t.Fatal(err)
		}

		if _, err := pool.Exec(ctx, `
			UPDATE follower_edges SET source_event_id = $1
			WHERE follower_pubkey = $2 AND followed_pubkey = $3
		`, first.ID, first.Pubkey, kept); err != nil {
			t.Fatal(err)
		}
		inconsistent := signedCrawlEvent(t, 11, now+2, [][]string{{"p", kept}})
		_, work = stageWithBudget(t, inconsistent, fixtureWAL, true)
		if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
			t.Fatal(err)
		}
		checkCanonical(t, inconsistent, false, 0)
		finish(t, work)
	})

	t.Run("near envelope refresh removes only the changed edge", func(t *testing.T) {
		tags := make([][]string, 14999)
		for i := range tags {
			tags[i] = []string{"p", fmt.Sprintf("%064x", i+1000)}
		}
		event := signedCrawlEvent(t, 15002, 111, tags)
		started := time.Now()
		_, work := stageWithBudget(t, event, 512<<20, true)
		if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
			t.Fatal(err)
		}
		checkCanonical(t, event, true, len(tags))
		t.Logf("refresh targets=%d bytes=%d elapsed=%v", len(tags), len(event.RawJSON), time.Since(started))
		finish(t, work)
		if _, err := pool.Exec(ctx, `UPDATE jobs SET payload=jsonb_set(payload,'{refresh_grant,expires_at}',to_jsonb(now()-interval '1 second')) WHERE id=$1 AND status='succeeded'`, work.ID); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("expired attempts leave no accepted work", func(t *testing.T) {
		tags := make([][]string, 0, 65)
		for i := range 65 {
			tags = append(tags, []string{"p", fmt.Sprintf("%064x", i+3000)})
		}
		for _, spec := range []struct {
			key     uint64
			tags    [][]string
			expired bool
		}{{6, tags, true}, {7, nil, true}} {
			event := signedCrawlEvent(t, spec.key, 160, spec.tags)
			input, work := stage(t, event)
			if spec.expired {
				input.ValidUntil = time.Now().Add(-time.Second)
				work.Payload, _ = json.Marshal(input)
			}
			if err := processContactCrawlImport(ctx, st, handlers, work); err != nil {
				t.Fatal(err)
			}
			checkCanonical(t, event, false, 0)
			finish(t, work)
		}
	})
}

func signedCrawlPrivateKey(seed uint64) *btcec.PrivateKey {
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], seed)
	key, _ := btcec.PrivKeyFromBytes(raw[:])
	return key
}

func signedCrawlKey(seed uint64) string {
	return hex.EncodeToString(schnorr.SerializePubKey(signedCrawlPrivateKey(seed).PubKey()))
}

func signedCrawlEvent(t testing.TB, keySeed uint64, timestamp int64, tags [][]string) model.Event {
	t.Helper()
	if tags == nil {
		tags = [][]string{}
	}
	priv := signedCrawlPrivateKey(keySeed)
	key := hex.EncodeToString(schnorr.SerializePubKey(priv.PubKey()))
	content := "{}"
	encoded, err := json.Marshal([]any{0, key, timestamp, 3, tags, content})
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(encoded)
	signature, err := schnorr.Sign(priv, sum[:])
	if err != nil {
		t.Fatal(err)
	}
	event := model.Event{
		ID: hex.EncodeToString(sum[:]), Pubkey: key, CreatedAt: timestamp, Kind: 3,
		Sig: hex.EncodeToString(signature.Serialize()), Content: content,
	}
	event.RawJSON, err = json.Marshal(map[string]any{
		"id": event.ID, "pubkey": key, "created_at": timestamp, "kind": 3,
		"sig": event.Sig, "content": content, "tags": tags,
	})
	if err != nil {
		t.Fatal(err)
	}
	return event
}

// BenchmarkContactCrawlFirstImport measures the signed first-import path on
// PostgreSQL. Run on an otherwise idle disposable server to attribute WAL.
func BenchmarkContactCrawlFirstImport(b *testing.B) {
	for _, size := range []int{1, 64, 547, 1000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			ctx := b.Context()
			pool := dbtest.SetupSchemaPool(b, ctx, dbtest.DatabaseURL(b, "contact crawl benchmark"), "crawl_bench")
			if err := store.Migrate(ctx, pool, "crawl-benchmark"); err != nil {
				b.Fatal(err)
			}
			if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
				b.Fatal(err)
			}
			st, queue, handlers := store.NewPostgresStore(pool), jobs.NewQueue(pool), derivation.NewHandlers(pool)
			tags := make([][]string, 0, size)
			for i := range size {
				tags = append(tags, []string{"p", fmt.Sprintf("%064x", i+1_000_000)})
			}
			var walBefore string
			if err := pool.QueryRow(ctx, `SELECT pg_current_wal_insert_lsn()::text`).Scan(&walBefore); err != nil {
				b.Fatal(err)
			}
			var seed uint64
			for b.Loop() {
				seed++
				event := signedCrawlEvent(b, seed, 200, tags)
				if _, err := pool.Exec(ctx, `INSERT INTO contact_list_crawl (pubkey, hop) VALUES ($1, 0)`, event.Pubkey); err != nil {
					b.Fatal(err)
				}
				authors, err := st.ClaimContactListFirstImport(ctx, event.Pubkey, time.Minute)
				if err != nil || len(authors) != 1 || authors[0].Pubkey != event.Pubkey {
					b.Fatalf("claim author = %+v, %v", authors, err)
				}
				now := time.Now().UTC()
				if err := queue.EnqueueContactCrawlImport(ctx, jobs.ContactCrawlImportPayload{
					Event: event.RawJSON, Relay: "wss://sample.example", ObservedAt: now, ValidUntil: now.Add(10 * time.Second),
					Author: event.Pubkey, ClaimToken: authors[0].Token, Cooldown: time.Hour,
					PermitProcess: strings.Repeat("a", 32), MaxWALBytes: 8 << 20,
				}); err != nil {
					b.Fatal(err)
				}
				work, err := queue.ClaimAvailableForPool(ctx, "benchmark", jobs.WorkerPoolBackfill, 1)
				if err != nil || len(work) != 1 {
					b.Fatalf("claim staged job = %+v, %v", work, err)
				}
				if err := processContactCrawlImport(ctx, st, handlers, work[0]); err != nil {
					b.Fatal(err)
				}
				if err := queue.CompleteJob(ctx, work[0].ID, "benchmark"); err != nil {
					b.Fatal(err)
				}
				var succeeded bool
				err = pool.QueryRow(ctx, `SELECT found_list FROM contact_list_crawl WHERE pubkey = $1`, event.Pubkey).Scan(&succeeded)
				if err != nil || !succeeded {
					b.Fatalf("first import failed = %v, %v", succeeded, err)
				}
			}
			var walBytes int64
			if err := pool.QueryRow(ctx, `SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint`, walBefore).Scan(&walBytes); err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(walBytes)/float64(b.N), "wal_bytes/op")
		})
	}
}

func processContactCrawlImport(ctx context.Context, events *store.PostgresStore, handlers *derivation.Handlers, claim jobs.Job) error {
	return processCrawlWithControl(ctx, events, handlers, claim, "")
}
