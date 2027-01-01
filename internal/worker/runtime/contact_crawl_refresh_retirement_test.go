package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/qualification"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/retention"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

// TestContactCrawlRefreshRetirement separates the bounded refresh and its
// scoped retirement. Run on an otherwise idle disposable cluster to
// use the WAL deltas as operation cost measurements.
func TestContactCrawlRefreshRetirement(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("TEST_CRAWL_RETIREMENT_DATABASE_URL"))
	if databaseURL == "" {
		databaseURL = dbtest.DatabaseURL(t, "refresh retirement")
	}
	for _, fixture := range []struct {
		name                 string
		relays               int
		legacyTags           int
		wantError            error
		walMax               int64
		acceptedNotProjected bool
		wrongPredecessor     bool
		bridged              bool
		expiringPredecessor  bool
		expiringCandidate    bool
	}{
		{name: "small"},
		{name: "contended"},
		{name: "invalid_surviving_signature", wantError: retention.ErrCrawlRetirementDeferred},
		{name: "misaligned_timestamp", wantError: retention.ErrCrawlRetirementDeferred},
		{name: "balanced"},
		{name: "balanced_publisher_busy"},
		{name: "balanced_expired_publication"},
		{name: "balanced_changed_seeds"},
		{name: "balanced_near_envelope"},
		{name: "balanced_disjoint"},
		{name: "balanced_large_verified_profile"},
		{name: "historical_bridged_predecessor", bridged: true},
		{name: "legacy", relays: 128, legacyTags: 128},
		{name: "late_sighting_crosses_budget", relays: 511, wantError: retention.ErrCrawlRetirementDeferred},
		{name: "adversarial_relay_sightings", relays: 2048, legacyTags: 128, wantError: retention.ErrCrawlRetirementDeferred},
		{name: "separate_retirement_wal_brake", walMax: 1, wantError: retention.ErrCrawlRetirementWAL},
		{name: "different_expected_predecessor", wrongPredecessor: true},
		{name: "expiry_owns_predecessor", expiringPredecessor: true},
		{name: "expiry_owns_candidate", expiringCandidate: true},
		{name: "newer_accepted_winner", acceptedNotProjected: true, wantError: retention.ErrCrawlRetirementDeferred},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			ctx := t.Context()
			pool := dbtest.SetupSchemaPool(t, ctx, databaseURL, "crawl_retirement")
			if err := store.Migrate(ctx, pool, "crawl-retirement"); err != nil {
				t.Fatal(err)
			}
			if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
				t.Fatal(err)
			}
			st, queue, handlers := store.NewPostgresStore(pool), jobs.NewQueue(pool), derivation.NewHandlers(pool)
			st.Retention.SetIncrementalStatsReverser(handlers)
			const worker = "crawl-retirement-fixture"
			kept, removed, gained := strings.Repeat("3", 64), strings.Repeat("4", 64), strings.Repeat("5", 64)
			now := time.Now().UTC()
			previousTags := [][]string{{"p", kept}, {"p", removed}}
			if fixture.bridged {
				previousTags = append(previousTags, []string{"proxy", "legacy-bridge-event", "activitypub"})
			}
			for i := range fixture.legacyTags {
				previousTags = append(previousTags, []string{"legacy", fmt.Sprintf("legacy-%d", i)})
			}
			disjoint := fixture.name == "balanced_disjoint"
			currentTags := [][]string{{"p", kept}, {"p", gained}}
			if fixture.name == "balanced_near_envelope" || disjoint {
				if disjoint {
					currentTags[0][1] = strings.Repeat("6", 64)
				}
				// Both cases cross the 15,360 dirty threshold. Run the
				// largest disjoint fixture on the dedicated database
				// outside the repository-wide concurrent suites.
				size := 15000
				if disjoint && (os.Getenv("TEST_CRAWL_RETIREMENT_DATABASE_URL") == "" ||
					os.Getenv("TEST_CRAWL_RETIREMENT_CONCURRENT_SUITE") == "1") {
					size = 8000
				}
				for i := range size - 2 {
					tag := []string{"p", fmt.Sprintf("%064x", i+100)}
					previousTags = append(previousTags, tag)
					if disjoint {
						tag = []string{"p", fmt.Sprintf("%064x", i+20100)}
					}
					currentTags = append(currentTags, tag)
				}
			}
			expiry := []string{"expiration", fmt.Sprint(now.Add(time.Hour).Unix())}
			if fixture.expiringPredecessor {
				previousTags = append(previousTags, expiry)
			}
			if fixture.expiringCandidate {
				currentTags = append(currentTags, expiry)
			}
			previous := signedCrawlEvent(t, 7001, now.Unix()-60, previousTags)
			current := signedCrawlEvent(t, 7001, now.Unix(), currentTags)
			if err := st.InsertCanonicalEvent(ctx, previous, previousTags, "wss://sample.example", now); err != nil {
				t.Fatal(err)
			}
			bundle, err := queue.ClaimAvailable(ctx, worker, 1)
			if err != nil || len(bundle) != 1 || bundle[0].JobType != jobs.JobTypeDeriveEventBundle {
				t.Fatalf("claim ordinary derive bundle: %+v, %v", bundle, err)
			}
			if err := handlers.DeriveEventBundle(ctx, previous.ID); err != nil {
				t.Fatal(err)
			}
			if err := queue.CompleteJob(ctx, bundle[0].ID, worker); err != nil {
				t.Fatal(err)
			}
			if fixture.name == "balanced_near_envelope" || disjoint {
				// Fixture an already reconciled graph from the actual signed
				// predecessor. The separate first-import fixture starts cold.
				if _, err := pool.Exec(ctx, `INSERT INTO profile_public_stats(pubkey,follower_count,following_count,derivation_version)
                    SELECT followed_pubkey,1,0,$1::integer FROM follower_edges
                    UNION ALL SELECT follower_pubkey,0,count(*)::int,$1 FROM follower_edges GROUP BY follower_pubkey
                    ON CONFLICT(pubkey) DO UPDATE SET follower_count=excluded.follower_count,following_count=excluded.following_count,derivation_version=excluded.derivation_version`, derivation.ProfilePublicStatsVersion); err != nil {
					t.Fatal(err)
				}
				if _, err := pool.Exec(ctx, `DELETE FROM pending_profile_stats_recomputes WHERE pubkey IN (SELECT pubkey FROM profile_public_stats)`); err != nil {
					t.Fatal(err)
				}
			}
			if fixture.name == "balanced_large_verified_profile" {
				if _, err := pool.Exec(ctx, `INSERT INTO follower_edges
					(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
					SELECT $1,lpad(to_hex(n),64,'0'),$2,$3,1 FROM generate_series(1,300) n`, gained, previous.ID, previous.CreatedAt); err != nil {
					t.Fatal(err)
				}
				if _, err := pool.Exec(ctx, `INSERT INTO profile_public_stats(pubkey,follower_count,derivation_version)
					VALUES ($1,300,$2) ON CONFLICT(pubkey) DO UPDATE SET follower_count=300,derivation_version=$2`, gained, derivation.ProfilePublicStatsVersion); err != nil {
					t.Fatal(err)
				}
			}
			// Materialize pre-existing legacy rows from the signed predecessor.
			// Current kind-3 ingestion does not persist these duplicate values.
			_, err = pool.Exec(ctx, `
				INSERT INTO event_relays (event_id, pubkey, relay_url)
				SELECT $1, $2, format('wss://fixture-%s.example', n)
				FROM generate_series(1, $3::int) n;
			`, previous.ID, previous.Pubkey, fixture.relays)
			if err != nil {
				t.Fatal(err)
			}
			_, err = pool.Exec(ctx, `
				INSERT INTO event_tags(event_id, tag_name, tag_index, value_index, value)
				SELECT $1, 'legacy', n + 1, 0, format('legacy-%s', n - 1)
				FROM generate_series(1, $2::int) n
				ON CONFLICT DO NOTHING
			`, previous.ID, fixture.legacyTags)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `INSERT INTO contact_list_crawl (pubkey, hop) VALUES ($1, 0)`, current.Pubkey); err != nil {
				t.Fatal(err)
			}
			authority := store.LifecycleProposalRef{}
			refreshStore := interface {
				ClaimContactListRefresh(context.Context, string, string, time.Duration) ([]store.ContactListCrawlEntry, error)
			}(st)
			if strings.HasPrefix(fixture.name, "balanced") {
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
				refreshStore = active
				authority = store.LifecycleProposalRef{Generation: policy.Generation, Digest: policy.Digest}
				ctx = lifecycle.WithServingGeneration(ctx, policy)
			}
			authors, err := refreshStore.ClaimContactListRefresh(ctx, current.Pubkey, previous.ID, time.Minute)
			if err != nil || len(authors) != 1 {
				t.Fatalf("claim refresh author: %+v, %v", authors, err)
			}
			// Start the short-lived grant after preparing the fixture. The
			// execution window covers enqueue, claim and worker processing.
			if strings.HasPrefix(fixture.name, "balanced") {
				if _, err := pool.Exec(ctx, `INSERT INTO qualified_audience_count_seal(generation) VALUES(1);
                UPDATE qualified_audience_publication SET generation=1,phase='ready',snapshot_at=now(),published_at=now(),electorate_at=now(),expires_at=now()+interval '2 hours',moderation_revision=(SELECT revision FROM qualified_audience_moderation),invalidated=false`); err != nil {
					t.Fatal(err)
				}
				if _, err := pool.Exec(ctx, "INSERT INTO trust_seeds(pubkey) VALUES($1)", current.Pubkey); err != nil {
					t.Fatal(err)
				}
				if _, err := pool.Exec(ctx, "UPDATE qualified_audience_publication SET policy="+qualification.ScopeSQL); err != nil {
					t.Fatal(err)
				}
				if _, err := pool.Exec(ctx, "INSERT INTO qualified_audience_voters(pubkey) VALUES($1)", current.Pubkey); err != nil {
					t.Fatal(err)
				}
			}
			if disjoint {
				// Pre-existing work outside this voter must remain pending, including
				// when the swap needs synchronous repair of all affected targets.
				if _, err := pool.Exec(ctx, `INSERT INTO qualified_audience_dirty_targets(pubkey) VALUES(repeat('f',64));
 INSERT INTO qualified_audience_counts(pubkey,follower_count) SELECT followed_pubkey,1 FROM follower_edges`); err != nil {
					t.Fatal(err)
				}
			}
			// The separate retirement operation below exercises the enforced
			// WAL budget. Here the import grant isolates the refresh behavior.
			observedAt := time.Now().UTC()
			payload := jobs.ContactCrawlImportPayload{
				LifecycleGeneration: authority.Generation, LifecycleDigest: authority.Digest,
				Event: current.RawJSON, Relay: "wss://sample.example", ObservedAt: observedAt,
				ValidUntil: observedAt.Add(10 * time.Second), Author: current.Pubkey,
				ClaimToken: authors[0].Token, Cooldown: time.Hour,
			}
			grant := jobs.ContactCrawlRefreshGrant{
				Process: strings.Repeat("a", 32), Author: current.Pubkey, PredecessorEventID: previous.ID, CandidateEventID: current.ID,
				ExpiresAt: payload.ValidUntil, MaxWALBytes: (1 << 63) - 1, RetirementWALBytes: 32 << 20,
			}
			var controlDir string
			var unlock func()
			if strings.HasPrefix(fixture.name, "balanced") {
				controlDir = t.TempDir()
				yes, no, tier := true, false, 0
				payload.GraphTier = &tier
				grant.MaxWALBytes = 512 << 20
				lease := contactlist.Lease{Epoch: "trial", MountID: "1:2", PGSystemID: "34", ObservedAt: observedAt, Allow: &yes}
				payload.GraphEpoch, payload.GraphMount, payload.GraphPG = lease.Epoch, lease.MountID, lease.PGSystemID
				g := contactlist.GraphPressure{Lease: lease, Generation: authority.Generation, Digest: authority.Digest, Tier: &tier, Maintenance: &no, Mutate: true}
				for name, obj := range map[string]any{"admission.json": lease, "graph.json": g} {
					raw, err := json.Marshal(obj)
					if err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(controlDir+"/"+name, raw, 0600); err != nil {
						t.Fatal(err)
					}
				}

			}
			firstImport := payload
			firstImport.PermitProcess, firstImport.MaxWALBytes = grant.Process, grant.MaxWALBytes
			firstImport.Refresh, firstImport.RetirementWALBytes = true, grant.RetirementWALBytes
			if err := queue.EnqueueContactCrawlImport(ctx, firstImport); !errors.Is(err, jobs.ErrContactCrawlRefreshGrant) {
				t.Fatalf("first-import enqueue accepted refresh intent: %v", err)
			}
			mismatched := grant
			mismatched.CandidateEventID = previous.ID
			if err := queue.EnqueueContactCrawlRefresh(ctx, payload, mismatched); !errors.Is(err, jobs.ErrContactCrawlRefreshGrant) {
				t.Fatalf("refresh enqueue accepted a different signed candidate: %v", err)
			}
			if fixture.wrongPredecessor {
				grant.PredecessorEventID = strings.Repeat("e", 64)
			}
			if err := queue.EnqueueContactCrawlRefreshFenced(ctx, payload, grant, func(ctx context.Context, tx pgx.Tx) error {
				if err := store.FenceContactCrawl(ctx, tx, authority); err != nil {
					return err
				}
				return store.LockContactCrawlFirstImportTx(ctx, tx, authors[0])
			}); err != nil {
				t.Fatal(err)
			}
			work, err := queue.ClaimAvailableForPool(ctx, worker, jobs.WorkerPoolBackfill, 1)
			if err != nil || len(work) != 1 {
				t.Fatalf("claim durable refresh: %+v, %v", work, err)
			}
			if fixture.name == "small" {
				var reserved jobs.ContactCrawlImportPayload
				if err := json.Unmarshal(work[0].Payload, &reserved); err != nil {
					t.Fatal(err)
				}
				reserved.RefreshGrant = nil
				unapproved := work[0]
				unapproved.Payload, err = json.Marshal(reserved)
				if err != nil {
					t.Fatal(err)
				}
				if err := processContactCrawlImport(ctx, st, handlers, unapproved); !errors.Is(err, jobs.ErrContactCrawlRefreshGrant) {
					t.Fatalf("worker accepted a legacy refresh payload without a grant: %v", err)
				}
			}
			// The near-envelope case checks stale generation at the same event size.
			// Keep that negative attempt out of the disjoint case's live grant.
			if fixture.name == "balanced" || fixture.name == "balanced_near_envelope" {
				var reserved jobs.ContactCrawlImportPayload
				if err := json.Unmarshal(work[0].Payload, &reserved); err != nil {
					t.Fatal(err)
				}
				reserved.LifecycleGeneration, reserved.LifecycleDigest = 0, ""
				stale := work[0]
				stale.Payload, err = json.Marshal(reserved)
				if err != nil {
					t.Fatal(err)
				}
				if err := processContactCrawlImport(ctx, st, handlers, stale); err != nil {
					t.Fatal(err)
				}
				var exists bool
				if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT FROM events WHERE id=$1)", current.ID).Scan(&exists); err != nil || exists {
					t.Fatalf("stale completion changed the canonical event: %t %v", exists, err)
				}
			}
			walPosition := func() string {
				t.Helper()
				var position string
				if err := pool.QueryRow(ctx, `SELECT pg_current_wal_insert_lsn()::text`).Scan(&position); err != nil {
					t.Fatal(err)
				}
				return position
			}
			walSince := func(previous string) int64 {
				t.Helper()
				var size int64
				if err := pool.QueryRow(ctx, `
					SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint
				`, previous).Scan(&size); err != nil {
					t.Fatal(err)
				}
				return size
			}
			if fixture.name == "balanced_publisher_busy" {
				publisher, err := pool.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				unlock = func() { _ = publisher.Rollback(ctx) }
				defer unlock()
				if _, err := publisher.Exec(ctx, "SELECT pg_advisory_xact_lock(15704,1)"); err != nil {
					t.Fatal(err)
				}
			}
			if fixture.name == "balanced_changed_seeds" {
				if _, err := pool.Exec(ctx, "INSERT INTO trust_seeds(pubkey) VALUES(repeat('e',64))"); err != nil {
					t.Fatal(err)
				}
			}
			if fixture.name == "balanced_expired_publication" {
				if _, err := pool.Exec(ctx, "UPDATE qualified_audience_publication SET expires_at=now()"); err != nil {
					t.Fatal(err)
				}
			}
			refreshWAL, refreshStart := walPosition(), time.Now()
			if disjoint {
				t.Logf("disjoint worker grant remaining=%v", payload.ValidUntil.Sub(refreshStart))
			}
			if err := processCrawlWithControl(ctx, st, handlers, work[0], controlDir); err != nil {
				t.Fatal(err)
			}
			if err := queue.CompleteJob(ctx, work[0].ID, worker); err != nil {
				t.Fatal(err)
			}
			if controlDir != "" {
				var dirty int
				var accepted bool
				if err := pool.QueryRow(ctx, `SELECT count(*),EXISTS(SELECT FROM events WHERE id=$1) FROM qualified_audience_dirty_targets`, current.ID).Scan(&dirty, &accepted); err != nil {
					t.Fatal(err)
				}
				if unlock != nil || fixture.name == "balanced_changed_seeds" || fixture.name == "balanced_expired_publication" {
					if accepted || dirty != 0 {
						t.Fatal("publication hold bypass")
					}
					return
				}
				if !accepted {
					var reason string
					err := pool.QueryRow(ctx, `SELECT coalesce(last_error,'') FROM contact_list_crawl WHERE pubkey=$1`, current.Pubkey).Scan(&reason)
					t.Logf("refresh settlement=%q settlement_read_error=%v", reason, err)
				}
				if disjoint {
					if !accepted || dirty != 15360 {
						t.Fatalf("expected bounded repair %t %d", accepted, dirty)
					}
					t.Logf("refresh elapsed=%v cluster_wal=%d", time.Since(refreshStart), walSince(refreshWAL))
					var pendingCount, cleanMismatches int
					var unrelated bool
					err := pool.QueryRow(ctx, `
						WITH expected AS (
							SELECT p AS pubkey, 0 AS count FROM unnest($1::text[]) p
							UNION ALL SELECT p,1 FROM unnest($2::text[]) p
						)
						SELECT count(*) FILTER(WHERE d.pubkey IS NOT NULL),
						       count(*) FILTER(WHERE d.pubkey IS NULL AND coalesce(c.follower_count,0)<>e.count),
						       EXISTS(SELECT FROM qualified_audience_dirty_targets WHERE pubkey=repeat('f',64))
						FROM expected e
						LEFT JOIN qualified_audience_dirty_targets d USING(pubkey)
						LEFT JOIN qualified_audience_counts c USING(pubkey)
						`, contactlist.Targets(previous.Pubkey, previousTags), contactlist.Targets(current.Pubkey, currentTags)).
						Scan(&pendingCount, &cleanMismatches, &unrelated)
					if err != nil || pendingCount != dirty-1 || cleanMismatches != 0 || !unrelated {
						t.Fatalf("repair pending=%d wrong clean=%d unrelated=%t err=%v", pendingCount, cleanMismatches, unrelated, err)
					}
					var pending bool
					err = pool.QueryRow(ctx, `
						SELECT r.status='pending' AND r.follower_count IS NULL
						FROM (SELECT pubkey FROM qualified_audience_dirty_targets
						      WHERE pubkey<>repeat('f',64) ORDER BY pubkey LIMIT 1) d
						CROSS JOIN LATERAL read_qualified_follower_count(d.pubkey,true) r
						`).Scan(&pending)
					if err != nil || !pending {
						t.Fatalf("unreconciled count served without verification: %t %v", pending, err)
					}
					before := contactlist.Targets(previous.Pubkey, previousTags)
					after := contactlist.Targets(current.Pubkey, currentTags)
					var countersMatch bool
					err = pool.QueryRow(ctx, `
						SELECT (SELECT count(*) FROM profile_public_stats WHERE pubkey=ANY($1) AND follower_count=0)=cardinality($1)
						   AND (SELECT count(*) FROM profile_public_stats WHERE pubkey=ANY($2) AND follower_count=1)=cardinality($2)
						   AND EXISTS (SELECT FROM profile_public_stats WHERE pubkey=$3 AND following_count=cardinality($2))
						   AND (SELECT count(*) FROM follower_edges WHERE follower_pubkey=$3)=cardinality($2)
						   AND (SELECT count(*) FROM follower_edges WHERE follower_pubkey=$3 AND source_event_id=$4 AND followed_pubkey=ANY($2))=cardinality($2)
						`, before, after, current.Pubkey, current.ID).Scan(&countersMatch)
					if err != nil || !countersMatch {
						t.Fatalf("full disjoint edge or profile counters differ: %t %v", countersMatch, err)
					}
				} else if !accepted || dirty != 2 {
					t.Fatalf("expected signed swap to dirty only changed targets: accepted=%t dirty=%d", accepted, dirty)
				}
			}
			if fixture.name == "balanced_large_verified_profile" {
				var counters int
				if err := pool.QueryRow(ctx, `SELECT follower_count FROM profile_public_stats WHERE pubkey=$1`, gained).Scan(&counters); err != nil || counters != 301 {
					t.Fatalf("refresh failed to apply a single genuine gain to the existing profile: %d %v", counters, err)
				}
			}
			if strings.HasPrefix(fixture.name, "balanced") {
				var winner string
				var edges, gains, losses int
				err := pool.QueryRow(ctx, `SELECT
				    (SELECT event_id FROM contact_lists_latest WHERE pubkey=$1),
				    (SELECT count(*) FROM follower_edges WHERE follower_pubkey=$1 AND source_event_id=$2),
				    (SELECT count(*) FROM follower_gain_events WHERE source_event_id=$2),
				    (SELECT count(*) FROM follower_loss_events WHERE follower_pubkey=$1 AND followed_pubkey=$3)`,
					current.Pubkey, current.ID, removed).Scan(&winner, &edges, &gains, &losses)
				if err != nil || winner != current.ID || edges != len(currentTags) || gains != 1 && !disjoint || disjoint && gains != len(currentTags) || losses != 1 {
					t.Fatalf("Balanced refresh settlement: winner=%s edges=%d gains=%d losses=%d error=%v", winner, edges, gains, losses, err)
				}
				if fixture.name == "balanced" || fixture.name == "balanced_near_envelope" || disjoint {
					due := time.Now().Add(time.Hour)
					cfg := config.WorkerConfig{DatasetEpoch: "trial", AdmissionMountID: "1:2", AdmissionPGSystemID: "34"}
					cfg.Shared.LifecyclePin = authority.Digest
					cfg.ReplaceableRetention.RunInterval = time.Minute
					attempt := func() (retention.CrawlRetirementResult, error) {
						result, _, err := retireContactAfterDrain(ctx, st, controlDir, cfg, due, now)
						return result, err
					}
					if result, err := attempt(); err != nil || result.Deleted || result.WALBytes != 0 {
						t.Fatalf("unapproved disposal %+v %v", result, err)
					}
					var grant contactlist.GraphPressure
					if _, err := contactlist.ReadControl(controlDir+"/graph.json", &grant); err != nil {
						t.Fatal(err)
					}
					grant.RetireUnspent = true
					raw, err := json.Marshal(grant)
					if err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(controlDir+"/graph.json", raw, 0600); err != nil {
						t.Fatal(err)
					}
					cfg.DatasetEpoch = "other"
					if r, err := attempt(); err != nil || r.Deleted || r.WALBytes != 0 {
						t.Fatal("mismatched worker binding")
					}
					cfg.DatasetEpoch = "trial"
					if fixture.name == "balanced" {
						until := time.Now().Add(10 * time.Second)
						// No matching aggregate authority may spend a reservation.
						for _, tc := range []struct {
							ok  bool
							pin string
						}{{false, authority.Digest}, {true, strings.Repeat("f", 64)}} {
							if _, err := st.RetireDueContact(ctx, due, now, until, authority.Generation, tc.pin, func() bool { return tc.ok }); !errors.Is(err, retention.ErrCrawlRetirementDeferred) {
								t.Fatalf("invalid aggregate grant %v", err)
							}
						}
						// Model six additional historical reservations behind the signed winner.
						if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
							if err := lifecycle.BindServingTransaction(ctx, tx); err != nil {
								return err
							}
							for j := range 6 {
								old := signedCrawlEvent(t, 7001, now.Unix()-100-int64(j), previousTags)
								if _, e := tx.Exec(ctx, `INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json,first_seen_at)
                            VALUES($1,$2,3,$3,$4,$5,$6,$7)`, old.ID, old.Pubkey, old.CreatedAt, old.Sig, old.Content, old.RawJSON, now); e != nil {
									return e
								}
								if _, e := tx.Exec(ctx, `INSERT INTO replaceable_event_purge(event_id,created_at,crawl_retire_wal_bytes,crawl_retire_reserved_at)
                            VALUES($1,$2,33554432,statement_timestamp())`, old.ID, old.CreatedAt); e != nil {
									return e
								}
							}
							return nil
						}); err != nil {
							t.Fatal(err)
						}

					}
					allowWrites := make(chan error, 1)
					if fixture.name == "balanced" {
						// Reproduce a denial at the ordinary drain boundary and a
						// new authority sample before the same callback expires.
						if err := os.WriteFile(controlDir+"/graph.json", []byte(`{"allow":false}`), 0600); err != nil {
							t.Fatal(err)
						}
						go func() {
							time.Sleep(100 * time.Millisecond)
							grant.ObservedAt = time.Now().UTC()
							raw, err := json.Marshal(grant)
							if err == nil {
								err = os.WriteFile(controlDir+"/next-graph.json", raw, 0600)
							}
							if err == nil {
								err = os.Rename(controlDir+"/next-graph.json", controlDir+"/graph.json")
							}
							allowWrites <- err
						}()
					}
					result, err := attempt()
					if fixture.name == "balanced" {
						if e := <-allowWrites; e != nil {
							t.Fatal(e)
						}
					}
					if again, e := store.NewPostgresStore(pool).ReserveContactRetirementWindow(ctx, authority); e != nil || again {
						t.Fatalf("restart reused retirement window %v %v", again, e)
					}
					if fixture.name == "balanced" {
						check := func(left int) {
							t.Helper()
							var n int
							if e := pool.QueryRow(ctx, `SELECT count(*) FROM replaceable_event_purge WHERE crawl_retire_wal_bytes IS NOT NULL`).Scan(&n); e != nil || n != left {
								t.Fatalf("expected %d outstanding, got %d: %v", left, n, e)
							}
						}
						if err != nil || result.Settled != 4 {
							t.Fatalf("first window %+v %v", result, err)
						}
						check(3)
						// Advance only the fixture clock gate, reopen the store and drain again.
						if _, e := pool.Exec(ctx, `UPDATE contact_list_crawl_cursor SET retirement_after=now()-interval '1 second' WHERE id=1`); e != nil {
							t.Fatal(e)
						}
						reopened := store.NewPostgresStore(pool)
						reopened.Retention.SetIncrementalStatsReverser(handlers)
						second, _, e := retireContactAfterDrain(ctx, reopened, controlDir, cfg, due, now)
						if e != nil || second.Settled != 3 {
							t.Fatalf("restart %+v %v", second, e)
						}
						check(0)
						t.Logf("two grants settled 4+3, cluster WAL %d + %d", result.WALBytes, second.WALBytes)
					}
					t.Logf("balanced targets=%d bytes=%d refresh and retirement=%v cluster_wal=%d retired=%+v", len(currentTags), len(previous.RawJSON), time.Since(refreshStart), walSince(refreshWAL), result)
					if err != nil || !result.Deleted {
						t.Fatalf("balanced retirement: %+v %v", result, err)
					}
					if disjoint {
						drainStart := time.Now()
						reconciled := 0
						for i := 0; i < 32; i++ {
							progress, err := st.AdvancePublicQualification(ctx, authority.Digest)
							if err != nil || progress.Generation != 1 || progress.Phase != "ready" {
								t.Fatalf("normal qualified audience drain: %+v %v", progress, err)
							}
							reconciled += progress.Reconciled
							if progress.Reconciled == 0 {
								break
							}
						}
						var final bool
						err := pool.QueryRow(ctx, `
							WITH expected AS (
								SELECT followed_pubkey AS pubkey, count(*) AS follower_count
								FROM follower_edges JOIN qualified_audience_voters v ON v.pubkey=follower_pubkey
								GROUP BY followed_pubkey
							)
							SELECT NOT EXISTS(SELECT FROM qualified_audience_dirty_targets)
							   AND NOT EXISTS (
							       SELECT FROM expected FULL JOIN qualified_audience_counts USING(pubkey,follower_count)
							       WHERE expected.pubkey IS NULL OR qualified_audience_counts.pubkey IS NULL
							   )
							`).Scan(&final)
						if err != nil || !final || reconciled != 15360 {
							t.Fatalf("publisher drain parity: reconciled=%d exact=%t %v", reconciled, final, err)
						}
						t.Logf("normal publisher reconciled=%d elapsed=%v combined cluster_wal=%d", reconciled, time.Since(drainStart), walSince(refreshWAL))
					}
				}
				return
			}
			if fixture.wrongPredecessor || fixture.expiringPredecessor || fixture.expiringCandidate {
				var winner string
				var accepted, reserved bool
				err := pool.QueryRow(ctx, `
					SELECT (SELECT event_id FROM contact_lists_latest WHERE pubkey=$2),
					       EXISTS (SELECT 1 FROM events WHERE id=$1),
					       EXISTS (SELECT 1 FROM replaceable_event_purge WHERE event_id=$3 AND crawl_retire_wal_bytes IS NOT NULL)
				`, current.ID, current.Pubkey, previous.ID).Scan(&winner, &accepted, &reserved)
				if err != nil || winner != previous.ID || accepted || reserved {
					t.Fatalf("out-of-scope refresh modified graph or reserve: %q, %t, %t (%v)", winner, accepted, reserved, err)
				}
				return
			}
			refreshElapsed, refreshBytes := time.Since(refreshStart), walSince(refreshWAL)
			// Even an aggressive cleanup cutoff must preserve the single
			// slot while the current refresh grant can still be presented.
			if _, err := queue.PurgeTerminalJobs(ctx, time.Now().Add(time.Hour), time.Now().Add(time.Hour), 10); err != nil {
				t.Fatal(err)
			}
			if err := queue.CheckContactCrawlImportSlot(ctx, grant.Process); !errors.Is(err, jobs.ErrContactCrawlImportOccupied) {
				t.Fatalf("settled refresh did not retain the slot through its grant: %v", err)
			}
			if err := queue.EnqueueContactCrawlRefresh(ctx, payload, grant); !errors.Is(err, jobs.ErrContactCrawlImportOccupied) {
				t.Fatalf("settled refresh grant authorized replay: %v", err)
			}

			// A later ordinary sighting remains legal even after a refresh
			// has superseded the event. An admission-time count is a floor
			// for retention, not an enforceable deferred-write ceiling.
			if err := st.InsertEventRelayProvenance(ctx, previous.ID, "wss://late.example", now.Add(time.Second), previous.Pubkey); err != nil {
				t.Fatal(err)
			}
			var relays, tags, queued int
			err = pool.QueryRow(ctx, `
				SELECT (SELECT count(*) FROM event_relays WHERE event_id = $1),
				       (SELECT count(*) FROM event_tags WHERE event_id = $1),
				       (SELECT count(*) FROM replaceable_event_purge WHERE event_id = $1)
			`, previous.ID).Scan(&relays, &tags, &queued)
			if err != nil || relays != fixture.relays+2 || tags != fixture.legacyTags || queued != 1 {
				t.Fatalf("deferred rows: relays=%d tags=%d queued=%d err=%v", relays, tags, queued, err)
			}
			if fixture.acceptedNotProjected {
				newer := signedCrawlEvent(t, 7001, now.Unix()+1, [][]string{{"p", gained}})
				if err := st.InsertCanonicalEvent(ctx, newer, [][]string{{"p", gained}}, "wss://sample.example", now); err != nil {
					t.Fatal(err)
				}
			}
			expired, deadGrace := now.Add(time.Hour), now.Add(-time.Hour)
			if purged, err := st.PurgeSupersededReplaceableEvents(ctx, expired, deadGrace, 1); err != nil || purged != 0 {
				t.Fatalf("ordinary retention bypassed the scoped reserve: %d (%v)", purged, err)
			}
			if fixture.bridged {
				var bridged bool
				err := pool.QueryRow(ctx, `SELECT proxy_id<>'' FROM event_attributes WHERE event_id=$1`, previous.ID).Scan(&bridged)
				if err != nil || !bridged {
					t.Fatalf("signed predecessor is not in bridged retention: %t (%v)", bridged, err)
				}
				purged, err := st.PurgeBridgedEvents(ctx, 1)
				if err != nil || purged.Deleted != 0 {
					t.Fatalf("bridged retention bypassed the scoped reserve: %+v (%v)", purged, err)
				}
			}
			permit := retention.CrawlRetirementPermit{
				EventID:    previous.ID,
				ValidUntil: time.Now().Add(10 * time.Second), PressureHealthyUntil: time.Now().Add(10 * time.Second),
				PressureSafe: true, MaxWALBytes: 32 << 20,
			}
			if fixture.walMax > 0 {
				permit.MaxWALBytes = fixture.walMax
			}
			if _, err := st.PurgeCrawlRefreshPredecessor(ctx, expired, deadGrace, retention.CrawlRetirementPermit{}); !errors.Is(err, retention.ErrCrawlRetirementDeferred) {
				t.Fatalf("missing permit unexpectedly authorized retirement: %v", err)
			}
			if fixture.name == "small" {
				var claimed bool
				if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM applied_stat_deltas WHERE projection='author_hourly_activity' AND event_id=$1)
 AND EXISTS(SELECT FROM profile_public_stats WHERE pubkey=$2 AND time_joined=$3)`, previous.ID, current.Pubkey, previous.CreatedAt).Scan(&claimed); err != nil || !claimed {
					t.Fatalf("missing prior credit or profile minimum: %v", err)
				}
			}
			switch fixture.name {
			case "invalid_surviving_signature":
				if _, err := pool.Exec(ctx, `UPDATE events SET raw_json=jsonb_set(raw_json,'{sig}',to_jsonb(repeat('0',128))) WHERE id=$1`, current.ID); err != nil {
					t.Fatal(err)
				}
			case "misaligned_timestamp":
				if _, err := pool.Exec(ctx, `UPDATE contact_lists_latest SET created_at=created_at+1 WHERE pubkey=$1`, current.Pubkey); err != nil {
					t.Fatal(err)
				}
			case "contended":
				guard, err := pool.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = guard.Rollback(ctx) }()
				if _, err := guard.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('nostrmash-author-recent-delete'))`); err != nil {
					t.Fatal(err)
				}
				busy, err := st.PurgeCrawlRefreshPredecessor(ctx, expired, deadGrace, permit)
				if !errors.Is(err, lifecycle.ErrRetentionDeleteBusy) || busy.Deleted {
					t.Fatalf("expected safe busy hold, got %+v %v", busy, err)
				}
				if err := guard.Rollback(ctx); err != nil {
					t.Fatal(err)
				}
				var spent time.Time
				if err := pool.QueryRow(ctx, `SELECT crawl_retire_spent_at FROM replaceable_event_purge p JOIN events e ON p.event_id=e.id WHERE e.id=$1 AND p.crawl_retire_attempts=1`, previous.ID).Scan(&spent); err != nil {
					t.Fatal(err)
				}
				if _, err := st.PurgeCrawlRefreshPredecessor(ctx, expired, deadGrace, permit); !errors.Is(err, retention.ErrCrawlRetirementDeferred) {
					t.Fatalf("spent claim reused: %v", err)
				}
				permit.ExpectedSpentAt = &spent
			}
			retireStart := time.Now()
			retired, err := st.PurgeCrawlRefreshPredecessor(ctx, expired, deadGrace, permit)
			retireElapsed := time.Since(retireStart)
			if fixture.wantError != nil {
				if retired.Deleted || !errors.Is(err, fixture.wantError) {
					t.Fatalf("retirement should have stopped on %v: %+v (%v)", fixture.wantError, retired, err)
				}
				if relays > 512 && retired.ChildRows != 513 {
					t.Fatalf("oversized cascade did not stop at the sentinel: %+v", retired)
				}
			} else if err != nil || !retired.Deleted {
				t.Fatalf("verified scoped retirement did not succeed: %+v (%v)", retired, err)
			}
			if retired.Deleted && fixture.name == "small" {
				var aligned bool
				if err := pool.QueryRow(ctx, `SELECT
 NOT EXISTS(SELECT FROM applied_stat_deltas WHERE projection='author_hourly_activity' AND event_id=$1)
 AND EXISTS(SELECT FROM profile_public_stats WHERE pubkey=$2 AND time_joined=$3::bigint)
 AND (SELECT coalesce(sum(authored_event_count),0) FROM author_hourly_activity WHERE pubkey=$2)
 = (SELECT count(*) FROM applied_stat_deltas a JOIN events e ON e.id=a.event_id WHERE e.pubkey=$2 AND a.projection='author_hourly_activity')
 `, previous.ID, current.Pubkey, current.CreatedAt).Scan(&aligned); err != nil || !aligned {
					t.Fatalf("retirement left stale author state: %v", err)
				}
			}
			second, err := st.PurgeCrawlRefreshPredecessor(ctx, expired, deadGrace, permit)
			if second.Deleted || !errors.Is(err, retention.ErrCrawlRetirementDeferred) {
				t.Fatalf("spent reserve authorized another attempt: %+v (%v)", second, err)
			}

			var oldRows, currentEdges, transitions int
			err = pool.QueryRow(ctx, `
				SELECT (SELECT count(*) FROM (
				           SELECT 1 FROM events WHERE id = $1
				           UNION ALL SELECT 1 FROM event_relays WHERE event_id = $1
				           UNION ALL SELECT 1 FROM event_tags WHERE event_id = $1
				           UNION ALL SELECT 1 FROM replaceable_event_purge WHERE event_id = $1
				       ) retired),
				       (SELECT count(*) FROM follower_edges WHERE source_event_id = $2),
				       (SELECT count(*) FROM follower_gain_events WHERE source_event_id = $2) +
				       (SELECT count(*) FROM follower_loss_events WHERE follower_pubkey = $3 AND followed_pubkey = $4)
			`, previous.ID, current.ID, current.Pubkey, removed).Scan(&oldRows, &currentEdges, &transitions)
			wantOldRows := 0
			if fixture.wantError != nil {
				wantOldRows = 2 + relays + tags
			}
			if err != nil || oldRows != wantOldRows || currentEdges != 2 || transitions != 2 {
				t.Fatalf("retirement changed live graph evidence: old=%d (want %d) edges=%d transitions=%d error=%v",
					oldRows, wantOldRows, currentEdges, transitions, err)
			}
			if fixture.name == "late_sighting_crosses_budget" {
				readSpend := func(wantAttempts int, wantRelays int) time.Time {
					t.Helper()
					var spent time.Time
					var oversized bool
					var attempts, remaining int
					err := pool.QueryRow(ctx, `SELECT crawl_retire_spent_at,crawl_retire_oversized,crawl_retire_attempts,
					    (SELECT count(*) FROM event_relays WHERE event_id=$1)
					    FROM replaceable_event_purge WHERE event_id=$1`, previous.ID).Scan(&spent, &oversized, &attempts, &remaining)
					if err != nil || !oversized || attempts != wantAttempts || remaining != wantRelays {
						t.Fatalf("oversized state: oversized=%t attempts=%d relays=%d: %v", oversized, attempts, remaining, err)
					}
					return spent
				}
				previousSpend := readSpend(1, relays)
				permit.ExpectedSpentAt, permit.TrimOversized, permit.MaxWALBytes = &previousSpend, true, 1
				aborted, err := st.PurgeCrawlRefreshPredecessor(ctx, expired, deadGrace, permit)
				if aborted.Deleted || aborted.Trimmed != 0 || !errors.Is(err, retention.ErrCrawlRetirementWAL) {
					t.Fatalf("tiny reauthorization did not spend and abort: %+v (%v)", aborted, err)
				}
				latestSpend := readSpend(2, relays)
				permit.MaxWALBytes = 32 << 20
				if _, err := st.PurgeCrawlRefreshPredecessor(ctx, expired, deadGrace, permit); !errors.Is(err, retention.ErrCrawlRetirementDeferred) {
					t.Fatalf("stale reauthorization was accepted: %v", err)
				}
				permit.ExpectedSpentAt = &latestSpend
				trimmed, err := st.PurgeCrawlRefreshPredecessor(ctx, expired, deadGrace, permit)
				if err != nil || trimmed.Deleted || trimmed.Trimmed != 64 {
					t.Fatalf("bounded auxiliary cleanup failed: %+v (%v)", trimmed, err)
				}
				latestSpend = readSpend(3, relays-64)
				if purged, err := st.PurgeSupersededReplaceableEvents(ctx, expired, deadGrace, 1); err != nil || purged != 0 {
					t.Fatalf("ordinary retention took a partially resolved predecessor: %d (%v)", purged, err)
				}
				permit.ExpectedSpentAt, permit.TrimOversized = &latestSpend, false
				settled, err := st.PurgeCrawlRefreshPredecessor(ctx, expired, deadGrace, permit)
				if err != nil || !settled.Deleted {
					t.Fatalf("explicit final retirement failed: %+v (%v)", settled, err)
				}
				t.Logf("oversized cleanup: aborted WAL=%d, trim WAL=%d, final WAL=%d", aborted.WALBytes, trimmed.WALBytes, settled.WALBytes)
			}

			t.Logf("scoped predecessor with %d relay sightings and %d legacy tags; refresh=%s, %d cluster WAL bytes; retirement=%s, %+v",
				relays, tags, refreshElapsed, refreshBytes, retireElapsed, retired)
		})
	}
}

func TestRetireContactDrainBudget(t *testing.T) {
	due := 7
	drain := func(remaining time.Duration, allowed func() bool, fail bool) (retention.CrawlRetirementResult, error) {
		return retireContactBatch(time.Now().Add(remaining), allowed, func() (retention.CrawlRetirementResult, error) {
			if fail {
				return retention.CrawlRetirementResult{WALBytes: 99}, retention.ErrCrawlRetirementWAL
			}
			if due == 0 {
				return retention.CrawlRetirementResult{}, nil
			}
			due--
			return retention.CrawlRetirementResult{Deleted: true, WALBytes: 32 << 20, ChildRows: 1}, nil
		})
	}
	yes := func() bool { return true }
	if r, e := drain(time.Second, yes, false); e != nil || r.Deleted || due != 7 {
		t.Fatalf("short grant %+v %v", r, e)
	}
	if r, e := drain(time.Minute, yes, false); e != nil || !r.Deleted || r.WALBytes != 128<<20 || r.ChildRows != 4 || due != 3 {
		t.Fatalf("bound %+v %v", r, e)
	}
	if r, e := drain(time.Minute, func() bool { return due == 3 }, false); e != nil || r.ChildRows != 1 || due != 2 {
		t.Fatalf("revocation %+v %v", r, e)
	}
	if r, e := drain(time.Minute, yes, true); !errors.Is(e, retention.ErrCrawlRetirementWAL) || r.WALBytes != 99 || due != 2 {
		t.Fatalf("ambiguous settlement %+v %v", r, e)
	}
	if r, e := drain(time.Minute, yes, false); e != nil || r.ChildRows != 2 || due != 0 {
		t.Fatalf("resume %+v %v", r, e)
	}
}

func TestWaitForContactRetirement(t *testing.T) {
	t.Run("a denial until cutoff never offers a grant", func(t *testing.T) {
		now := time.Now()
		read := func(time.Time) (contactlist.GraphPressure, bool, bool) {
			return contactlist.GraphPressure{}, false, false
		}
		if _, ok := waitForContactRetirement(context.Background(), now, now.Add(5*time.Millisecond), time.Millisecond, read); ok {
			t.Fatal("an unavailable lease admitted retirement")
		}
	})
	t.Run("past cutoff does not sample a newly ready lease", func(t *testing.T) {
		now := time.Now()
		read := func(time.Time) (contactlist.GraphPressure, bool, bool) {
			t.Fatal("retirement probed authority after its cutoff")
			return contactlist.GraphPressure{}, true, false
		}
		if _, ok := waitForContactRetirement(context.Background(), now, now, time.Millisecond, read); ok {
			t.Fatal("retirement accepted a sample after the cutoff")
		}
	})
	t.Run("cancellation prevents probing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		now := time.Now()
		read := func(time.Time) (contactlist.GraphPressure, bool, bool) {
			t.Fatal("canceled retirement probed authority")
			return contactlist.GraphPressure{}, false, false
		}
		if _, ok := waitForContactRetirement(ctx, now, now.Add(time.Second), time.Millisecond, read); ok {
			t.Fatal("canceled retirement acquired authority")
		}
	})
	t.Run("rechecks cooldown and returns the exact fresh grant", func(t *testing.T) {
		now := time.Now()
		next := now.Add(3 * time.Millisecond)
		read := func(sample time.Time) (contactlist.GraphPressure, bool, bool) {
			if sample.Before(next) {
				return contactlist.GraphPressure{}, false, false
			}
			return contactlist.GraphPressure{Lease: contactlist.Lease{ObservedAt: sample}}, true, false
		}
		grant, ok := waitForContactRetirement(context.Background(), next, now.Add(time.Second), time.Millisecond, read)
		if !ok || grant.ObservedAt.Before(next) {
			t.Fatalf("admission returned before cooldown or discarded the fresh sample: %+v", grant)
		}
	})
	t.Run("definitive opt-out ends the wait", func(t *testing.T) {
		now := time.Now()
		calls := 0
		read := func(time.Time) (contactlist.GraphPressure, bool, bool) {
			calls++
			return contactlist.GraphPressure{}, false, true
		}
		if _, ok := waitForContactRetirement(context.Background(), now, now.Add(time.Second), time.Millisecond, read); ok || calls != 1 {
			t.Fatalf("opt-out must stop after one check, checks=%d", calls)
		}
	})
}

func TestWorkerGraphAdmissionReasons(t *testing.T) {
	now := time.Now().UTC()
	allow, deny, tier := true, false, 0
	live := contactlist.Lease{
		Allow: &allow, Epoch: "test", MountID: "1:2", PGSystemID: "3", ObservedAt: now,
	}
	graph := contactlist.GraphPressure{
		Lease: live, Generation: 1, Digest: strings.Repeat("a", 64),
		Tier: &tier, Mutate: true, Maintenance: &deny,
	}
	tests := []struct {
		name, reason string
		alter        func(*contactlist.Lease, *contactlist.GraphPressure)
	}{
		{name: "ready"},
		{name: "live hold", reason: "live_pressure_hold", alter: func(l *contactlist.Lease, _ *contactlist.GraphPressure) { l.Allow = &deny }},
		{name: "graph hold", reason: "graph_mutation_hold", alter: func(_ *contactlist.Lease, g *contactlist.GraphPressure) { g.Mutate = false }},
		{name: "stale graph", reason: "lease_not_fresh", alter: func(_ *contactlist.Lease, g *contactlist.GraphPressure) { g.ObservedAt = now.Add(-15 * time.Second) }},
		{name: "wrong mount", reason: "lease_identity_mismatch", alter: func(_ *contactlist.Lease, g *contactlist.GraphPressure) { g.MountID = "7:1" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			l, g := live, graph
			if tt.alter != nil {
				tt.alter(&l, &g)
			}
			for name, control := range map[string]any{"admission.json": l, "graph.json": g} {
				raw, err := json.Marshal(control)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(dir+"/"+name, raw, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, reason := workerGraphAdmission(dir, now); reason != tt.reason {
				t.Fatalf("admission reason = %q, want %q", reason, tt.reason)
			}
			if _, allowed := workerGraphWindow(dir, now); allowed != (tt.reason == "") {
				t.Fatalf("worker admission disagreed with the observed reason %q", tt.reason)
			}
		})
	}
}
