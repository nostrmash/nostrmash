package api

import (
	"encoding/json"
	"testing"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorPerformanceRanksAcrossDays(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "creator performance"), "creator_performance")
	_, err := pool.Exec(ctx, `
		CREATE TABLE events(id text,pubkey text,kind int,created_at bigint,compact_reply boolean DEFAULT false);
		CREATE TABLE reply_count_contributions(source_event_id text,target_event_id text,source_created_at bigint,source_pubkey text,target_pubkey text);
		CREATE TABLE thread_edges(child_event_id text,parent_event_id text);
		CREATE TABLE reaction_events(event_id text,target_event_id text,target_pubkey text,reactor_pubkey text,created_at bigint);
		CREATE TABLE repost_events(event_id text,target_event_id text,target_pubkey text,reposter_pubkey text,created_at bigint,quote text);
		CREATE TABLE jobs(status text,created_at timestamptz,job_type text);
		INSERT INTO events VALUES ('older','creator',1,20,false);
		INSERT INTO events SELECT 'new-' || d || '-' || w,'creator',1,1000+d*86400,false
			FROM generate_series(0,6) d CROSS JOIN generate_series(1,8) w;
		INSERT INTO reaction_events SELECT 'old-' || d || '-' || n,'older','creator','reader',1001+d*86400
			FROM generate_series(0,6) d CROSS JOIN generate_series(1,9) n;
		INSERT INTO reaction_events SELECT 'new-' || d || '-' || w || '-' || n,'new-' || d || '-' || w,'creator','reader',1001+d*86400
			FROM generate_series(0,6) d CROSS JOIN generate_series(1,8) w CROSS JOIN generate_series(1,10) n;
		INSERT INTO reaction_events VALUES ('self','older','creator','creator',1000);
		INSERT INTO repost_events VALUES ('native','older','creator','reader',1000,NULL), ('quote','older','creator','reader',1000,'Quote');
	`)
	if err != nil {
		t.Fatal(err)
	}
	bounds := []int64{1000, 87400, 173800, 260200, 346600, 433000, 519400, 605800}
	h := Handlers{pool: pool}
	days, leaders, workDays, err := h.readCreatorPerformance(ctx, "creator", bounds, 1000, "{[1000,605800)}", 606000, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	var rows []struct {
		Coverage     string
		Posts        int
		Reactions    int
		Reposts      int
		Interactions int
	}
	if err := json.Unmarshal(days, &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 7 || rows[0].Coverage != "covered" || rows[0].Posts != 8 || rows[0].Reactions != 89 ||
		rows[0].Reposts != 1 || rows[0].Interactions != 90 {
		t.Fatalf("unexpected days: %s", days)
	}
	var works []struct {
		ID, Metric  string
		Rank, Value int
	}
	if err := json.Unmarshal(leaders, &works); err != nil {
		t.Fatal(err)
	}
	if len(works) != 3 || works[0].ID != "older" || works[0].Metric != "interactions" ||
		works[0].Value != 64 || works[0].Rank != 1 || works[1].Value != 63 {
		t.Fatalf("the old note should win the week: %s", leaders)
	}
	if len(workDays) != 0 {
		t.Fatalf("the existing response should omit work days: %s", workDays)
	}
	_, _, workDays, err = h.readCreatorPerformance(ctx, "creator", bounds, 1000, "{[1000,87400)}", 606000, 1, 9)
	if err != nil {
		t.Fatal(err)
	}
	type workDay struct {
		Coverage string
		Targets  int
		Works    []struct {
			ID                          string
			Reactions, Replies, Reposts int
		}
	}
	var series []workDay
	if err := json.Unmarshal(workDays, &series); err != nil {
		t.Fatal(err)
	}
	if len(series) != 7 || series[0].Coverage != "covered" || series[1].Coverage != "unconfirmed" ||
		series[0].Targets != 9 || len(series[0].Works) != 9 || series[0].Works[8].ID != "older" ||
		series[0].Works[8].Reactions != 9 || series[0].Works[8].Reposts != 1 {
		t.Fatalf("expected source-aligned days without top-rank truncation: %s", workDays)
	}
	_, _, workDays, err = h.readCreatorPerformance(ctx, "creator", bounds, 87400, "{[1000,605800)}", 606000, 1, 8)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(workDays, &series); err != nil {
		t.Fatal(err)
	}
	if series[0].Coverage != "unavailable" || series[0].Works != nil || series[1].Coverage != "limited" ||
		series[1].Works != nil || series[1].Targets != 9 {
		t.Fatalf("expired and limited days must withhold work values: %s", workDays)
	}
}
