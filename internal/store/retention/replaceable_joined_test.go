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
	base := seen.Unix()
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
	if _, err := pool.Exec(ctx, "DROP TRIGGER refuse_joined ON profile_public_stats"); err != nil {
		t.Fatal(err)
	}
	n, err := s.PurgeSupersededReplaceableEvents(ctx, before, before, 10)
	if err != nil || n != 4 {
		t.Fatalf("purge n=%d err=%v", n, err)
	}
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM events", 2)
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
   ANALYZE events; ANALYZE profile_public_stats; ANALYZE replaceable_event_purge;
 `); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	n, err := s.PurgeSupersededReplaceableEvents(ctx, start, start, 2000)
	if err != nil || n != 2000 {
		t.Fatalf("purge n=%d err=%v", n, err)
	}
	t.Logf("2000 distinct authors, 1998 changed minimums in %s", time.Since(start))
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM replaceable_event_purge", 0)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM events", 2002)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM profile_public_stats WHERE time_joined=200 AND note_count=0", 1998)
	assertRetentionScalar(t, ctx, pool, "SELECT count(*) FROM profile_public_stats WHERE time_joined IN (90,100) AND note_count=1", 2)
}
