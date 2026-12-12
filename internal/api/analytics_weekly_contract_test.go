package api

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

type analyticsWeeklyFixture struct {
	Now    time.Time `json:"now"`
	Source struct {
		Article string        `json:"article"`
		Label   string        `json:"label"`
		Replies []weeklyReply `json:"replies"`
		Zaps    []struct {
			ID      string          `json:"id"`
			At      int64           `json:"at"`
			Sats    int64           `json:"sats"`
			Event   *string         `json:"event"`
			Address string          `json:"address"`
			Request json.RawMessage `json:"request"`
		} `json:"zaps"`
	} `json:"source"`
	Expected  weeklyAnalytics `json:"expected"`
	Corrected weeklyAnalytics `json:"corrected"`
}

func TestWeeklyAnalyticsSharedContract(t *testing.T) {
	fixtureBytes, err := os.ReadFile("testdata/analytics-weekly-v3.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture analyticsWeeklyFixture
	if err := json.Unmarshal(fixtureBytes, &fixture); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "analytics weekly contract"), "weekly_contract")
	apply := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	apply(weeklyEvidenceTestSchema)
	creator := fixture.Expected.Pubkey
	article := fixture.Source.Article
	apply("INSERT INTO events VALUES ($1,$2,30023,$3,false)", article, creator, fixture.Source.Label)
	for _, reply := range fixture.Source.Replies {
		apply("INSERT INTO events VALUES ($1,$2,1,$3,false)", reply.ID, reply.Actor, reply.Excerpt)
		apply("INSERT INTO thread_edges VALUES ($1,$2,$3)", reply.ID, reply.Parent, reply.Root)
		apply("INSERT INTO reply_count_contributions VALUES ($1,$2,$3,$4,$5)", reply.ID, article, creator, reply.Actor, reply.At)
	}
	for _, zap := range fixture.Source.Zaps {
		apply("INSERT INTO events VALUES ($1,'provider',9735,'',false)", zap.ID)
		apply("INSERT INTO zap_receipts VALUES ($1,$2,$3,$4,$5,$6)", zap.ID, zap.At, zap.Sats, zap.Address, zap.Event, creator)
		if string(zap.Request) != "null" {
			apply("INSERT INTO event_tags VALUES ($1,'description',0,$2)", zap.ID, string(zap.Request))
		}
	}
	h := Handlers{pool: pool}
	assertRead := func(expected weeklyAnalytics) {
		t.Helper()
		got, err := h.readWeeklyAnalytics(ctx, creator, expected.Start, expected.End, expected.CoverageStart, true)
		if err != nil {
			t.Fatal(err)
		}
		got.MeasuredAt = fixture.Now
		if !reflect.DeepEqual(got, expected) {
			actual, _ := json.Marshal(got)
			t.Fatalf("shared projection or revision changed: %s", actual)
		}
	}

	assertRead(fixture.Expected)
	// Retained contribution metadata can outlive a removed public event.
	apply("DELETE FROM events WHERE id=$1", fixture.Source.Replies[0].ID)
	assertRead(fixture.Corrected)
}
