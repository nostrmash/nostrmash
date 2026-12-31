package trust_test

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/trust"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

const signedAudienceTarget = "000000000000000000000000000000000000000000000000000000000000000a"

type signedAudienceList struct {
	id, source string
	payload    []byte
}

func makeSignedAudienceList(tb testing.TB, author, degree, revision int, followsTarget bool) signedAudienceList {
	tb.Helper()
	var scalar [32]byte
	binary.BigEndian.PutUint64(scalar[24:], uint64(100+author))
	private, public := btcec.PrivKeyFromBytes(scalar[:])
	pubkey := hex.EncodeToString(schnorr.SerializePubKey(public))
	tags := make([][]string, 0, degree+1)
	if followsTarget {
		tags = append(tags, []string{"p", signedAudienceTarget})
	}
	// The large list retains most relationships. Smaller lists alternate sets.
	offset := revision % 2 * min(128, degree)
	for i := 0; i < degree; i++ {
		tags = append(tags, []string{"p", fmt.Sprintf("%064x", (author+1)*10000+offset+i)})
	}
	const kind, content = 3, ""
	createdAt := 1_700_000_000 + revision
	canonical, err := json.Marshal([]any{0, pubkey, createdAt, kind, tags, content})
	if err != nil {
		tb.Fatal(err)
	}
	digest := sha256.Sum256(canonical)
	signature, err := schnorr.Sign(private, digest[:])
	if err != nil {
		tb.Fatal(err)
	}
	id := hex.EncodeToString(digest[:])
	raw, err := json.Marshal(map[string]any{
		"id": id, "pubkey": pubkey, "created_at": createdAt,
		"kind": kind, "tags": tags, "content": content, "sig": hex.EncodeToString(signature.Serialize()),
	})
	if err != nil {
		tb.Fatal(err)
	}
	return signedAudienceList{id, pubkey, raw}
}

type signedAudienceFixture struct {
	tb        testing.TB
	ctx       context.Context
	pool      *pgxpool.Pool
	live      *live.Processor
	derive    *derivation.Handlers
	publisher *trust.Trust
}

func newSignedAudienceFixture(tb testing.TB) signedAudienceFixture {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	tb.Cleanup(cancel)
	pool := dbtest.SetupSchemaPool(tb, ctx, dbtest.DatabaseURL(tb, "signed_audience"), "signed_audience")
	derivationbootstrap.MustMigrate(tb, ctx, pool, "test-v1")
	var integrated bool
	err := pool.QueryRow(ctx, `SELECT to_regprocedure('certify_observed_follower_count(text,integer)') IS NOT NULL`).Scan(&integrated)
	if err != nil {
		tb.Fatal(err)
	}
	if !integrated {
		tb.Skip("requires the integrated observed certificate migration")
	}
	processor, err := live.NewProcessor(slog.New(slog.NewTextHandler(io.Discard, nil)), store.NewPostgresStore(pool), nostr.Options{})
	if err != nil {
		tb.Fatal(err)
	}
	return signedAudienceFixture{tb, ctx, pool, processor, derivation.NewHandlers(pool), trust.New(pool)}
}

func (f signedAudienceFixture) write(list signedAudienceList) {
	f.tb.Helper()
	if err := f.live.Handle(f.ctx, "wss://fixture.invalid", list.payload); err != nil {
		f.tb.Fatal(err)
	}
	if err := f.derive.UpdateReplaceableState(f.ctx, list.id); err != nil {
		f.tb.Fatal(err)
	}
	if err := f.derive.ProjectContactListsLatest(f.ctx, list.id); err != nil {
		f.tb.Fatal(err)
	}
}

func (f signedAudienceFixture) exec(sql string, arguments ...any) {
	f.tb.Helper()
	if _, err := f.pool.Exec(f.ctx, sql, arguments...); err != nil {
		f.tb.Fatal(err)
	}
}

func (f signedAudienceFixture) enroll(seed string) {
	f.tb.Helper()
	f.exec(`INSERT INTO trust_seeds(pubkey) VALUES ($1)`, seed)
	f.exec(`INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops)
		VALUES ($1,0,true,0)`, seed)
	f.exec(`SELECT enroll_observed_follower_certificate($1)`, signedAudienceTarget)
	var status string
	err := f.pool.QueryRow(f.ctx, `SELECT certify_observed_follower_count($1,64)`, signedAudienceTarget).Scan(&status)
	if err != nil || status != "ready" {
		f.tb.Fatalf("certification = %s/%v", status, err)
	}
}

func (f signedAudienceFixture) drain() (progress trust.QualifiedAudienceProgress, slices int) {
	f.tb.Helper()
	for slices = 1; slices <= 24; slices++ {
		next, err := f.publisher.AdvanceQualifiedAudience(f.ctx)
		if err != nil {
			f.tb.Fatal(err)
		}
		progress.Reconciled += next.Reconciled
		progress.Electorate += next.Electorate
		progress.Aggregation += next.Aggregation
		progress.Repair += next.Repair
		progress.Generation, progress.Phase = next.Generation, next.Phase
		if next.Phase == "ready" && next.Reconciled == 0 {
			return progress, slices
		}
	}
	f.tb.Fatalf("qualification did not drain: %+v", progress)
	return progress, 0
}

func (f signedAudienceFixture) assertCounts(observed int64, qualifiedStatus string, qualified int64) {
	f.tb.Helper()
	var raw, count *int64
	var status string
	err := f.pool.QueryRow(f.ctx, `
		SELECT c.follower_count,q.status,q.follower_count
		FROM observed_follower_certificates c
		CROSS JOIN LATERAL read_qualified_follower_count(c.pubkey,c.follower_count IS NOT NULL) q
		WHERE c.pubkey=$1
	`, signedAudienceTarget).Scan(&raw, &status, &count)
	if err != nil || raw == nil || *raw != observed || status != qualifiedStatus ||
		(status == "ready" && (count == nil || *count != qualified)) || (status != "ready" && count != nil) {
		var observedText, qualifiedText = "null", "null"
		if raw != nil {
			observedText = fmt.Sprint(*raw)
		}
		if count != nil {
			qualifiedText = fmt.Sprint(*count)
		}
		f.tb.Fatalf("observed=%s qualified=%s/%s err=%v, want %d/%s/%d",
			observedText, status, qualifiedText, err, observed, qualifiedStatus, qualified)
	}
}

func TestQualifiedAudienceSignedWritersAndUnchangedElectorate(t *testing.T) {
	f := newSignedAudienceFixture(t)
	first := makeSignedAudienceList(t, 0, 640, 0, true)
	f.write(first)
	f.enroll(first.source)
	initial, _ := f.drain()
	f.assertCounts(1, "ready", 1)

	// A lock on the publisher session protects against an overlapping run.
	// Ordinary signed writes must still update the observed certificate and
	// withhold qualification until another publisher can reconcile.
	holder, err := f.pool.Acquire(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Release()
	if _, err := holder.Exec(f.ctx, `SELECT pg_advisory_lock(15704,1)`); err != nil {
		t.Fatal(err)
	}
	locked := true
	defer func() {
		if locked {
			_, _ = holder.Exec(f.ctx, `SELECT pg_advisory_unlock(15704,1)`)
		}
	}()
	f.write(makeSignedAudienceList(t, 0, 0, 1, false))
	f.assertCounts(0, "pending", 0)
	progress, err := f.publisher.AdvanceQualifiedAudience(f.ctx)
	if err != nil || progress != (trust.QualifiedAudienceProgress{}) {
		t.Fatalf("overlapping publisher = %+v/%v", progress, err)
	}
	var unlocked bool
	if err := holder.QueryRow(f.ctx, `SELECT pg_advisory_unlock(15704,1)`).Scan(&unlocked); err != nil || !unlocked {
		t.Fatalf("release overlapping publisher lock = %v/%v", unlocked, err)
	}
	locked = false

	// Simulate a fresh trust publication with exactly the same voter set.
	// Its new generation still has to publish exact post-write counts.
	f.exec(`UPDATE trust_graph_snapshot SET refreshed_at=clock_timestamp()`)
	f.publisher = trust.New(f.pool)
	progress, _ = f.drain()
	if progress.Generation != initial.Generation+1 {
		t.Fatalf("renewed generation = %d, want %d", progress.Generation, initial.Generation+1)
	}
	var voters, matches int
	var policy string
	err = f.pool.QueryRow(f.ctx, `
		SELECT count(*), count(*) FILTER (WHERE v.pubkey=$1), p.policy
		FROM qualified_audience_voters v CROSS JOIN qualified_audience_publication p GROUP BY p.policy
	`, first.source).Scan(&voters, &matches, &policy)
	if err != nil || voters != 1 || matches != 1 || policy != trust.QualifiedAudiencePolicy {
		t.Fatalf("renewed electorate = %d/%d/%s/%v", voters, matches, policy, err)
	}
	f.assertCounts(0, "ready", 0)
	f.write(makeSignedAudienceList(t, 0, 640, 2, true))
	f.assertCounts(1, "pending", 0)
	progress, _ = f.drain()
	if progress.Generation != initial.Generation+1 {
		t.Fatalf("same snapshot unexpectedly started generation %d", progress.Generation)
	}
	f.assertCounts(1, "ready", 1)
}

// BenchmarkQualifiedAudienceSignedWriters requires the integrated schema and
// an exclusive disposable database cluster so the WAL delta is attributable to
// this workload. Run with -benchtime=1x. It calls the same accepted-event and
// projection handlers as production while excluding queue scheduling.
func BenchmarkQualifiedAudienceSignedWriters(b *testing.B) {
	for _, mode := range []string{"statement-triggers-detached", "installed-idle", "qualification-and-certificate-active"} {
		b.Run(mode, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				f := newSignedAudienceFixture(b)
				degrees := []int{3000, 640, 640, 192, 192, 192, 192, 32, 32, 32, 32, 32}
				var updates []signedAudienceList
				for revision := 0; revision <= 4; revision++ {
					for author, degree := range degrees {
						list := makeSignedAudienceList(b, author, degree, revision, revision%2 == 0 || author != 0)
						if revision == 0 {
							f.write(list)
						} else {
							updates = append(updates, list)
						}
					}
				}
				switch mode {
				case "statement-triggers-detached":
					f.exec(`ALTER TABLE follower_edges DISABLE TRIGGER qualified_audience_edges_insert;
						ALTER TABLE follower_edges DISABLE TRIGGER qualified_audience_edges_delete;
						ALTER TABLE follower_edges DISABLE TRIGGER observed_follower_edges_inserted;
						ALTER TABLE follower_edges DISABLE TRIGGER observed_follower_edges_deleted`)
				case "qualification-and-certificate-active":
					f.enroll(updates[0].source)
					f.exec(`INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops,refreshed_at)
						SELECT unnest($1::text[]),2,false,2,refreshed_at FROM trust_graph_snapshot WHERE pubkey=$2`,
						[]string{updates[1].source, updates[3].source, updates[7].source}, updates[0].source)
					f.drain()
					f.assertCounts(int64(len(degrees)), "ready", 4)
				}
				f.exec("CHECKPOINT")
				var before string
				if err := f.pool.QueryRow(f.ctx, `SELECT pg_current_wal_insert_lsn()::text`).Scan(&before); err != nil {
					b.Fatal(err)
				}
				durations := make([]time.Duration, 0, len(updates))
				start := time.Now()
				for _, list := range updates {
					at := time.Now()
					f.write(list)
					durations = append(durations, time.Since(at))
				}
				wall := time.Since(start)
				var wal, dirty int64
				var after string
				if err := f.pool.QueryRow(f.ctx, `
					SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint,
					       (SELECT count(*) FROM qualified_audience_dirty_targets), pg_current_wal_insert_lsn()::text
				`, before).Scan(&wal, &dirty, &after); err != nil {
					b.Fatal(err)
				}
				if got := f.live.Snapshot().Valid; got != uint64(len(degrees)+len(updates)) {
					b.Fatalf("accepted=%d", got)
				}
				slices.Sort(durations)
				p95 := durations[(95*len(durations)+99)/100-1]
				b.Logf("%d signed replacements: wall=%s p95=%s generated WAL=%d bytes dirty=%d", len(updates), wall, p95, wal, dirty)
				if mode == "qualification-and-certificate-active" {
					f.assertCounts(int64(len(degrees)), "pending", 0)
					start = time.Now()
					progress, slices := f.drain()
					drain := time.Since(start)
					var drainWAL, countSpace int64
					if err := f.pool.QueryRow(f.ctx, `
						SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint,
						       pg_total_relation_size('qualified_audience_counts')
					`, after).Scan(&drainWAL, &countSpace); err != nil {
						b.Fatal(err)
					}
					if err := f.pool.QueryRow(f.ctx, `
						WITH expected AS (
							SELECT e.followed_pubkey AS pubkey,count(*) AS n FROM follower_edges e
							JOIN qualified_audience_voters v ON v.pubkey=e.follower_pubkey GROUP BY e.followed_pubkey
						)
						SELECT count(*) FROM expected FULL JOIN qualified_audience_counts c USING (pubkey)
						WHERE COALESCE(expected.n,0)<>COALESCE(c.follower_count,0)
					`).Scan(&dirty); err != nil || dirty != 0 {
						b.Fatalf("qualification oracle mismatches=%d/%v", dirty, err)
					}
					f.assertCounts(int64(len(degrees)), "ready", 4)
					b.Logf("drain=%s slices=%d reconciled=%d generated WAL=%d bytes unlogged count relation=%d bytes exact parity",
						drain, slices, progress.Reconciled, drainWAL, countSpace)
				}
			}
		})
	}
}

func TestRetainedMembershipRefreshKeepsCertificatesAndLimitsDirtyTargets(t *testing.T) {
	f := newSignedAudienceFixture(t)
	first := makeSignedAudienceList(t, 0, 1300, 0, true)
	f.exec(`INSERT INTO profile_public_stats(pubkey,derivation_version)
  SELECT lpad(to_hex(n),64,'0'),1 FROM generate_series(10000,11199) n`)
	f.write(first)
	f.enroll(first.source)
	f.drain()
	f.assertCounts(1, "ready", 1)
	second := makeSignedAudienceList(t, 0, 1300, 1, true)
	f.write(second)
	f.assertCounts(1, "ready", 1)
	var aligned, dirty, correct int
	err := f.pool.QueryRow(f.ctx, `SELECT
  (SELECT count(*) FROM follower_edges WHERE follower_pubkey=$1 AND source_event_id=$2),
  (SELECT count(*) FROM qualified_audience_dirty_targets),
  (SELECT count(*) FROM profile_public_stats p JOIN generate_series(10000,11199) n ON p.pubkey=lpad(to_hex(n),64,'0')
   WHERE follower_count=CASE WHEN n<10128 THEN 0 ELSE 1 END)`, first.source, second.id).Scan(&aligned, &dirty, &correct)
	if err != nil || aligned != 1301 || dirty != 256 || correct != 1200 {
		t.Fatalf("aligned=%d dirty=%d counters=%d err=%v", aligned, dirty, correct, err)
	}
	f.drain()
	f.assertCounts(1, "ready", 1)
}
