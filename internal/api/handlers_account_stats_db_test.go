package api

import (
	"context"
	"testing"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestAccountStatsCountsPostingWindowsAndDormantProfiles(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "account stats"), "accountstats")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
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
	data, err := (Handlers{pool: pool}).accountStatsPayload(ctx)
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
}
