package api

import (
	"testing"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorAcrossSeriesRequiresCoverageAndSeparateNotes(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "across series"), "across_creator_series")
	_, err := pool.Exec(ctx, `
		CREATE TABLE events(id text,pubkey text,kind int,created_at bigint,compact_reply boolean DEFAULT false);
		CREATE TABLE reply_count_contributions(source_event_id text,target_event_id text,source_created_at bigint,source_pubkey text,target_pubkey text);
		CREATE TABLE event_hashtags(event_id text,hashtag text,author_pubkey text);
		CREATE TABLE thread_edges(child_event_id text,parent_event_id text);
		CREATE TABLE jobs(status text,created_at timestamptz,job_type text);
		INSERT INTO events VALUES ('new','creator',1,600,false),('old','creator',1,500,false),('dual','creator',1,500,false);
		INSERT INTO event_hashtags VALUES ('new','now','creator'),('old','before','creator'),('dual','now','creator'),('dual','before','creator');
		INSERT INTO events SELECT 'r'||n,'p'||n,1,100100,false FROM generate_series(1,10) n;
		INSERT INTO events SELECT 'p'||n,'p'||n,1,2200,false FROM generate_series(6,15) n;
		INSERT INTO reply_count_contributions SELECT 'r'||n,'new',100100,'p'||n,'creator' FROM generate_series(1,10) n;
		INSERT INTO reply_count_contributions SELECT 'p'||n,'old',2200,'p'||n,'creator' FROM generate_series(6,15) n;
		INSERT INTO thread_edges SELECT 'r'||n,'new' FROM generate_series(1,10) n;
		INSERT INTO thread_edges SELECT 'p'||n,'old' FROM generate_series(6,15) n;
		INSERT INTO events VALUES ('dual-new','p11',1,110000,false),('dual-old','p1',1,2000,false);
		INSERT INTO reply_count_contributions VALUES ('dual-new','dual',110000,'p11','creator'),('dual-old','dual',2000,'p1','creator');
		INSERT INTO thread_edges VALUES ('dual-new','dual'),('dual-old','dual');
	`)
	if err != nil {
		t.Fatal(err)
	}
	h := Handlers{pool: pool}
	period := seriesWindow{LookbackStart: 1000, Start: 100000, End: 200000}
	result := h.readAcrossCreatorSeries(ctx, "creator", "now", "before", period, 999, 300000, "{[1000,300000)}")
	if result == nil || result.Status != "covered" || result.Accounts == nil || *result.Accounts != 10 ||
		result.PriorAccounts == nil || *result.PriorAccounts != 10 || result.Returning == nil || *result.Returning != 5 {
		t.Fatalf("expected five accounts replying across distinct series: %+v", result)
	}
	result = h.readAcrossCreatorSeries(ctx, "creator", "now", "before", period, 999, 300000, "{[100000,300000)}")
	if result == nil || result.Status != "unconfirmed" || result.Accounts != nil || result.Returning != nil {
		t.Fatalf("both periods must have coverage: %+v", result)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM reply_count_contributions WHERE source_event_id='r6'"); err != nil {
		t.Fatal(err)
	}
	result = h.readAcrossCreatorSeries(ctx, "creator", "now", "before", period, 999, 300000, "{[1000,300000)}")
	if result == nil || result.Status != "split_withheld" || result.Returning != nil {
		t.Fatalf("expected small overlap to be withheld: %+v", result)
	}
}
