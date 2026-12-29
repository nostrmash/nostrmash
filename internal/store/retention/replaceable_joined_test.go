package retention_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/retention"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestSupersededRetainedMinimum(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "superseded minimum"), "replaceable_joined")
	derivationbootstrap.MustMigrate(t, ctx, pool, "superseded-minimum")
	handlers := derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{IncrementalProfilePublicStats: boolPtr(true)})
	s := retention.New(pool)
	s.SetIncrementalStatsReverser(handlers)
	st := store.NewPostgresStore(pool)
	seen := time.Now().UTC().Add(-96 * time.Hour)
	base := seen.Truncate(time.Hour).Unix()
	for i, kind := range []int{0, 10002} {
		pub := fmt.Sprintf("%064x", i+11)
		tags := [][]string{}
		if kind == 10002 {
			tags = [][]string{{"r", "wss://relay.one"}}
		}
		for j := 0; j < 3; j++ {
			id := fmt.Sprintf("%064x", 30+3*i+j)
			e := newDerivedEvent(id, pub, kind, base+int64(j), tags, "{}", seen)
			if err := st.InsertCanonicalEvent(ctx, e, tags, "wss://relay.one", seen); err != nil {
				t.Fatal(err)
			}
			if err := handlers.DeriveEventBundle(ctx, id); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, "DELETE FROM jobs WHERE idempotency_key=$1", "derive_event_bundle:"+id); err != nil {
				t.Fatal(err)
			}
		}
	}
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM replaceable_event_purge", 4)
	assertRetentionScalar(t, ctx, pool, fmt.Sprintf("SELECT count(*) FROM profile_public_stats WHERE time_joined=%d", base), 2)
	assertRetentionScalar(t, ctx, pool, "SELECT sum(authored_event_count) FROM author_hourly_activity", 6)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM applied_stat_deltas WHERE projection='author_hourly_activity'", 6)
	before := time.Now().UTC().Add(-24 * time.Hour)
	// An unavailable projection must leave both the victims and the queue
	// intact. Fail the write itself after the deletes have executed.
	if _, err := pool.Exec(ctx, `CREATE FUNCTION refuse_joined() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN RAISE EXCEPTION 'fixture refused minimum'; END $$;
	CREATE TRIGGER refuse_joined BEFORE UPDATE OF time_joined ON profile_public_stats
	FOR EACH ROW EXECUTE FUNCTION refuse_joined()`); err != nil {
		t.Fatal(err)
	}
	if n, err := s.PurgeSupersededReplaceableEvents(ctx, before, before, 10); err == nil || n != 0 || !strings.Contains(err.Error(), "fixture refused minimum") {
		t.Fatalf("failed refresh n=%d err=%v", n, err)
	}
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM replaceable_event_purge", 4)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM events", 6)
	assertRetentionScalar(t, ctx, pool, "SELECT sum(authored_event_count) FROM author_hourly_activity", 6)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM applied_stat_deltas WHERE projection='author_hourly_activity'", 6)
	if _, err := pool.Exec(ctx, "DROP TRIGGER refuse_joined ON profile_public_stats"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE FUNCTION refuse_hourly() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'fixture refused hourly'; END $$;
    CREATE TRIGGER reject_hourly BEFORE UPDATE OF authored_event_count ON author_hourly_activity
    FOR EACH ROW EXECUTE FUNCTION refuse_hourly()`); err != nil {
		t.Fatal(err)
	}
	if n, err := s.PurgeSupersededReplaceableEvents(ctx, before, before, 10); err == nil || n != 0 || !strings.Contains(err.Error(), "fixture refused hourly") {
		t.Fatalf("expected hourly rollback n=%d err=%v", n, err)
	}
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM events", 6)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM applied_stat_deltas WHERE projection='author_hourly_activity'", 6)
	assertRetentionScalar(t, ctx, pool, fmt.Sprintf("SELECT count(*) FROM profile_public_stats WHERE time_joined=%d", base), 2)
	if _, err := pool.Exec(ctx, "DROP TRIGGER reject_hourly ON author_hourly_activity"); err != nil {
		t.Fatal(err)
	}
	n, err := s.PurgeSupersededReplaceableEvents(ctx, before, before, 10)
	if err != nil || n != 4 {
		t.Fatalf("purge n=%d err=%v", n, err)
	}
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM events", 2)
	assertRetentionScalar(t, ctx, pool, "SELECT sum(authored_event_count) FROM author_hourly_activity", 2)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM applied_stat_deltas WHERE projection='author_hourly_activity'", 2)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM replaceable_event_purge", 0)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM profile_public_stats p WHERE p.time_joined=(SELECT min(created_at) FROM events e WHERE e.pubkey=p.pubkey)", 2)
}

func TestSupersededRetainedMinimumBatch(t *testing.T) {
	ctx, pool, s := setupRetention(t)
	handlers := derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{IncrementalProfilePublicStats: boolPtr(true)})
	s.SetIncrementalStatsReverser(handlers)
	// Full configured batch, including unaffected and tied minimums.
	if _, err := pool.Exec(ctx, `
   INSERT INTO events (id,pubkey,created_at,kind,sig,content,raw_json,first_seen_at)
   SELECT 'old-'||i,'pub-'||i,100,0,'sig','','{}'::jsonb,now()-interval '4 days' FROM generate_series(1,2000) i;
   INSERT INTO events (id,pubkey,created_at,kind,sig,content,raw_json,first_seen_at)
   SELECT 'win-'||i,'pub-'||i,200,0,'sig','','{}'::jsonb,now()-interval '2 days' FROM generate_series(1,2000) i;
   INSERT INTO events (id,pubkey,created_at,kind,sig,content,raw_json,first_seen_at)
   VALUES ('kept','pub-1',90,1,'sig','','{}'::jsonb,now()),('tie','pub-2',100,1,'sig','','{}'::jsonb,now());
   INSERT INTO replaceable_state(pubkey,kind,d_tag,event_id,created_at,derivation_version)
   SELECT pubkey,kind,'',id,created_at,1 FROM events WHERE created_at=200;
   INSERT INTO profile_public_stats(pubkey,derivation_version,time_joined,note_count)
   SELECT pubkey,1,min(created_at),count(*) FILTER(WHERE kind=1) FROM events GROUP BY pubkey;
   INSERT INTO replaceable_event_purge(event_id,created_at)
   SELECT id,created_at FROM events WHERE kind=0 AND created_at=100;
   INSERT INTO author_hourly_activity(pubkey,activity_date,day_of_week,hour_of_day,authored_event_count,engagement_received,derivation_version)
   SELECT 'pub-'||i,'1970-01-01',4,0,2,7,1 FROM generate_series(1,1999) i;
   INSERT INTO applied_stat_deltas(event_id,projection)
   SELECT id,'author_hourly_activity' FROM events WHERE kind=0 AND id<>'old-1';
   INSERT INTO applied_stat_deltas(event_id,projection)
   SELECT id,'other_projection' FROM events WHERE kind=0 AND created_at=100;
   ANALYZE author_hourly_activity; ANALYZE applied_stat_deltas;
   ANALYZE events; ANALYZE profile_public_stats; ANALYZE replaceable_event_purge;
 `); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	n, err := s.PurgeSupersededReplaceableEvents(ctx, start, start, 2000)
	if err != nil || n != 2000 {
		t.Fatalf("purge n=%d err=%v", n, err)
	}
	t.Logf("2000 distinct authors, 1998 changed minimums and 1998 hourly debits in %s", time.Since(start))
	// No claim, no debit. Missing bucket stays absent, unrelated fields and
	// other claims stay intact. All retained winners remain claimed.
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM author_hourly_activity WHERE authored_event_count=1 AND engagement_received=7", 1998)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM author_hourly_activity WHERE pubkey='pub-1' AND authored_event_count=2", 1)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM author_hourly_activity WHERE pubkey='pub-2000'", 0)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM applied_stat_deltas WHERE projection='author_hourly_activity' AND event_id LIKE 'win-%'", 2000)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM applied_stat_deltas WHERE projection='author_hourly_activity' AND event_id LIKE 'old-%'", 0)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM applied_stat_deltas WHERE projection='other_projection'", 2000)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM replaceable_event_purge", 0)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM events", 2002)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM profile_public_stats WHERE time_joined=200 AND note_count=0", 1998)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM profile_public_stats WHERE time_joined IN (90,100) AND note_count=1", 2)
}

// A repair may have read the oldest retained event and written its timestamp
// without committing it yet. The purge sees the previous, stale projection.
func TestSupersededRetainedMinimumDuringRepair(t *testing.T) {
	ctx, pool, s := setupRetention(t)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	handlers := derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{IncrementalProfilePublicStats: boolPtr(true)})
	s.SetIncrementalStatsReverser(handlers)
	if _, err := pool.Exec(ctx, `
        INSERT INTO events (id,pubkey,created_at,kind,sig,content,raw_json,first_seen_at)
        VALUES ('old','pub',100,0,'sig','','{}'::jsonb,now()-interval '4 days'),
               ('win','pub',200,0,'sig','','{}'::jsonb,now()),
               ('wrap','pub',80,1059,'sig','','{}'::jsonb,now()),
               ('kept','other',90,1,'sig','','{}'::jsonb,now()),
               ('old2','other',100,0,'sig','','{}'::jsonb,now()-interval '4 days'),
               ('win2','other',200,0,'sig','','{}'::jsonb,now());
        INSERT INTO replaceable_state(pubkey,kind,d_tag,event_id,created_at,derivation_version)
        VALUES ('pub',0,'','win',200,1),('other',0,'','win2',200,1);
        INSERT INTO profile_public_stats(pubkey,derivation_version,time_joined) VALUES ('pub',1,50),('other',1,50);
        INSERT INTO replaceable_event_purge(event_id,created_at) VALUES ('old',100),('old2',100);
    `); err != nil {
		t.Fatal(err)
	}
	repair, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = repair.Rollback(context.Background()) }()
	if _, err = repair.Exec(ctx, "SELECT 1 FROM profile_public_stats WHERE pubkey='pub' FOR NO KEY UPDATE"); err != nil {
		t.Fatal(err)
	}
	if err = handlers.RefreshProfileTimeJoinedTx(ctx, repair, []string{"pub"}); err != nil {
		t.Fatal(err)
	}
	var stamp int64
	if err = repair.QueryRow(ctx, "SELECT time_joined FROM profile_public_stats WHERE pubkey='pub'").Scan(&stamp); err != nil || stamp != 100 {
		t.Fatalf("repair stamp=%d err=%v", stamp, err)
	}
	done := make(chan error, 1)
	go func() {
		at := time.Now()
		n, purgeErr := s.PurgeSupersededReplaceableEvents(ctx, at, at, 2)
		if purgeErr == nil && n != 2 {
			purgeErr = fmt.Errorf("purged %d, want two", n)
		}
		done <- purgeErr
	}()
	// Release on the actual lock wait. A purge that misses the author can
	// finish before that happens, in which case check its committed result too.
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	finished := false
wait:
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case err = <-done:
			if err != nil {
				t.Fatal(err)
			}
			finished = true
			break wait
		case <-ticker.C:
			var blocked bool
			if err = repair.QueryRow(ctx, `SELECT EXISTS(
                SELECT FROM pg_locks WHERE NOT granted AND locktype='transactionid'
                  AND transactionid=pg_current_xact_id()::xid
            )`).Scan(&blocked); err != nil {
				t.Fatal(err)
			}
			if blocked {
				break wait
			}
		}
	}
	if err = repair.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if !finished {
		if err = <-done; err != nil {
			t.Fatal(err)
		}
	}
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM events WHERE id IN ('old','old2')", 0)
	assertRetentionScalar(t, ctx, pool, "SELECT time_joined FROM profile_public_stats WHERE pubkey='pub'", 200)
	// The second victim was never the minimum. Its unrelated historical
	// discrepancy stays out of this forward repair.
	assertRetentionScalar(t, ctx, pool, "SELECT time_joined FROM profile_public_stats WHERE pubkey='other'", 50)
}
