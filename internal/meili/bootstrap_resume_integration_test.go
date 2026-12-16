package meili

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestFreshSchemaSearchBootstrapResumesAfterCancellation(t *testing.T) {
	dbURL := dbtest.DatabaseURL(t, "clean search bootstrap")
	meiliURL := dbtest.MeiliURL(t, "clean search bootstrap")
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbURL, "clean_search_bootstrap")
	if err := store.Migrate(ctx, pool, "pre-reset-rehearsal"); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Enabled: true, URL: meiliURL, MasterKey: dbtest.MeiliMasterKey()}
	first, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.EnsureIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	token := fmt.Sprintf("nmbootstrap%d", time.Now().UnixNano())
	var ids []string
	for i := 1; i <= 2; i++ {
		id := fmt.Sprintf("%s%d", token, i)
		raw := fmt.Sprintf(`{"id":%q,"kind":1,"content":%q}`, id, token)
		if _, err := pool.Exec(ctx, `
			INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
			VALUES ($1,'bootstrap-author',$2,1,'fixture',$3,$4::jsonb)
		`, id, time.Now().Unix(), token, raw); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}

	if err := first.SyncEventsBatch(ctx, pool, ids[:1]); err != nil {
		t.Fatal(err)
	}
	interrupted, stop := context.WithCancel(ctx)
	stop()
	if err := first.SyncEventsBatch(interrupted, pool, ids[1:]); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted batch = %v, want explicit cancellation", err)
	}

	restarted, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.SyncEventsBatch(ctx, pool, ids); err != nil {
		t.Fatal(err)
	}
	searcher := NewSearcher(restarted, store.NewPostgresStore(pool))
	results, err := searcher.SearchNotes(ctx, token, "", nil, "", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := make(map[string]int, len(ids))
	for _, raw := range results {
		var event struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(raw, &event); err != nil {
			t.Fatal(err)
		}
		found[event.ID]++
	}
	for _, id := range ids {
		if found[id] != 1 {
			t.Fatalf("searchable copies of %s after restart = %d, want one", id, found[id])
		}
	}
}
