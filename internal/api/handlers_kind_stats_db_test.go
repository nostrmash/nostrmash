package api

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestKindStatsLegacyAuthorDaysAndDateBoundary(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "kind stats"), "kindstats")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO kind_author_daily(day,kind,pubkey)
		SELECT (now() AT TIME ZONE 'utc')::date + offset_days, 1, 'same-author'
		FROM (VALUES (-2),(-1),(0),(1)) x(offset_days);
		INSERT INTO kind_activity_daily(day,kind,event_count,unique_authors)
		SELECT day, kind, 1, 1 FROM kind_author_daily;
	`); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	(Handlers{pool: pool}).GetKindStats(w, httptest.NewRequest("GET", "/api/v1/discovery/stats/kinds?window=24h", nil))
	var response struct {
		Families []struct {
			Kinds []struct {
				Authors int `json:"unique_authors"`
				Events  int `json:"event_count"`
			}
		}
	}
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil || w.Code != 200 {
		t.Fatalf("status=%d body=%s err=%v", w.Code, w.Body, err)
	}
	if len(response.Families) != 1 || len(response.Families[0].Kinds) != 1 {
		t.Fatalf("unexpected result %+v", response)
	}
	kind := response.Families[0].Kinds[0]
	if kind.Authors != 3 || kind.Events != 3 {
		t.Fatalf("legacy response should include yesterday, today and the future bucket, got %+v", kind)
	}
}
