package api

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/nostrmash/nostrmash/internal/accountstats"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestAccountStatsCountsPostingWindowsAndDormantProfiles(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "account stats"), "accountstats")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	if ts, err := accountstats.LastComputedUnix(ctx, pool); err != nil || ts != 0 {
		t.Fatalf("unpublished snapshot timestamp %v, %v", ts, err)
	}
	_, err := pool.Exec(ctx, `
		INSERT INTO profile_fields (pubkey, derivation_version) VALUES ('daily',1),('monthly',1),('dormant',1);
		INSERT INTO author_activity_daily (pubkey, activity_date, post_count)
		SELECT pubkey, (now() AT TIME ZONE 'utc')::date - ago, posts
		FROM (VALUES ('daily',1,1),('daily',7,1),('weekly_without_profile',7,2),
			('monthly',30,1),('dormant',31,1),('dormant',0,0)) AS activity(pubkey, ago, posts);
	`)
	if err != nil {
		t.Fatal(err)
	}
	data, err := accountstats.Compute(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]int64{
		"active_authors_1d": 1, "active_authors_7d": 2, "active_authors_30d": 3,
		"profiles": 3, "profiles_posted_30d": 2, "dormant_30d": 1,
	} {
		if data[key] != want {
			t.Errorf("%s = %v, want %d", key, data[key], want)
		}
	}

	if err := accountstats.Refresh(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if ts, err := accountstats.LastComputedUnix(ctx, pool); err != nil || ts <= 0 {
		t.Fatalf("published snapshot timestamp %v, %v", ts, err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM profile_fields"); err != nil {
		t.Fatal(err)
	}
	// A second worker joining the same cadence must retain the fresh snapshot.
	if err := accountstats.Refresh(ctx, pool); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	(Handlers{pool: pool}).GetAccountStats(w, httptest.NewRequest("GET", "/api/v1/discovery/stats/accounts", nil))
	var snapshot struct {
		Profiles   int64
		AccountAge []struct {
			Bucket  int
			Authors int64
		} `json:"account_age"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &snapshot); err != nil {
		t.Fatal(err)
	}
	if w.Code != 200 || snapshot.Profiles != 3 || len(snapshot.AccountAge) != 6 {
		t.Fatalf("snapshot read: status %d, body %s", w.Code, w.Body.String())
	}

	if _, err := pool.Exec(ctx, "UPDATE relay_window_snapshots SET computed_at = now() - interval '1 day' WHERE snapshot_label = 'account_stats_30d'"); err != nil {
		t.Fatal(err)
	}
	w = httptest.NewRecorder()
	(Handlers{pool: pool}).GetAccountStats(w, httptest.NewRequest("GET", "/api/v1/discovery/stats/accounts", nil))
	if err := json.Unmarshal(w.Body.Bytes(), &snapshot); err != nil {
		t.Fatal(err)
	}
	if w.Code != 200 || snapshot.Profiles != 0 {
		t.Fatalf("expired snapshot served: %s", w.Body.String())
	}
}
