package api

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorEngagementBounds(t *testing.T) {
	now := time.Date(2026, 3, 31, 12, 0, 0, 0, time.UTC)
	from := now.Unix() - 3*86400
	str := func(value int64) string { return strconv.FormatInt(value, 10) }
	// The caller supplies real local midnights. The middle day is only 23 hours long.
	bounds := []string{str(from), str(from + 86400), str(from + 47*3600), str(from + 71*3600)}
	parsed, selected, err := parseCreatorEngagementBounds(bounds, bounds[1], now)
	if err != nil || len(parsed) != 4 || selected != from+86400 {
		t.Fatalf("valid DST bounds: %v %d %v", parsed, selected, err)
	}
	for _, tc := range []struct {
		bounds []string
		day    string
	}{
		{bounds, bounds[3]},
		{bounds[:1], bounds[0]},
		{[]string{bounds[0], bounds[2]}, bounds[0]},
		{[]string{bounds[1], bounds[0]}, bounds[1]},
		{[]string{str(now.Unix()), str(now.Unix() + 86400)}, str(now.Unix())},
	} {
		if _, _, err := parseCreatorEngagementBounds(tc.bounds, tc.day, now); err == nil {
			t.Fatalf("accepted invalid bounds: %+v", tc)
		}
	}
	r := httptest.NewRequest(http.MethodGet, "/engagement?metric=other", nil)
	r.SetPathValue("pubkey", strings.Repeat("a", 64))
	w := httptest.NewRecorder()
	(Handlers{}).GetCreatorEngagement(w, r)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("invalid metric returned %d", w.Code)
	}
}

func TestCreatorEngagementReadOlderPostsAndCorrections(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "creator calendar"), "creator_calendar")
	_, err := pool.Exec(ctx, `
		CREATE TABLE events(id text,pubkey text,kind int,created_at bigint,content text,compact_reply boolean DEFAULT false);
		CREATE TABLE reply_count_contributions(source_event_id text,target_event_id text,source_created_at bigint,source_pubkey text,target_pubkey text);
		CREATE TABLE thread_edges(child_event_id text,parent_event_id text,root_event_id text);
		CREATE TABLE reaction_events(event_id text,target_event_id text,target_pubkey text,created_at bigint);
		CREATE TABLE repost_events(event_id text,target_event_id text,target_pubkey text,created_at bigint);
		CREATE TABLE zap_receipts(zap_receipt_id text,created_at bigint,amount_sats bigint,event_id text,receiver_pubkey text);
		CREATE TABLE jobs(status text,created_at timestamptz,job_type text);
		INSERT INTO events VALUES
		  ('old','creator',1,20,'Original note',false),('article','creator',30023,50,'Article',false),
		  ('foreign','other',1,50,'Other account',false),('dm','creator',4,50,'Private',false),
		  ('comment','reader',1,1000,'Hello',false),('self','creator',1,1001,'Self',false),
		  ('compact','reader',1,1002,'Incomplete',true),('zap','node',9735,1000,'',false),
		  ('profile-zap','node',9735,1009,'',false),('invalid-zap','node',1,1000,'',false);
		INSERT INTO thread_edges VALUES ('comment','old','old'),('self','old','old'),('compact','old','old');
		INSERT INTO reply_count_contributions VALUES
		  ('comment','old',1000,'reader','creator'),('self','old',1001,'creator','creator'),('compact','old',1002,'reader','creator');
		INSERT INTO reaction_events VALUES ('a','old','creator',1000),('b','article','creator',83900),
		  ('c','article','creator',170300),('x','foreign','creator',1000),('y','dm','creator',1000),('z','old','creator',999);
		INSERT INTO repost_events VALUES ('rp','article','creator',83900);
		INSERT INTO zap_receipts VALUES ('zap',1000,25,'old','creator'),('profile-zap',1009,75,NULL,'creator'),
		  ('invalid-zap',1000,100,'old','creator');
		INSERT INTO jobs VALUES ('pending',to_timestamp(83900),'project_reaction_events');
	`)
	if err != nil {
		t.Fatal(err)
	}
	bounds := []int64{1000, 83800, 170200, 256600}
	read := func(metric string, selected, retained, covered int64) creatorEngagement {
		t.Helper()
		source, jobTypes := creatorEngagementSource(metric)
		out, err := (Handlers{pool: pool}).readCreatorEngagement(ctx, "creator", metric, source, jobTypes, bounds, selected, time.Unix(260000, 0), retained, covered)
		if err != nil {
			t.Fatal(err)
		}
		if len(out.Days) != 3 || out.Selected != selected || out.Metric != metric {
			t.Fatalf("unexpected result: %+v", out)
		}
		return out
	}
	verifyDay := func(got creatorEngagementDay, status string, count int64) {
		t.Helper()
		if got.Status != status || (count < 0 && got.Count != nil) || (count >= 0 && (got.Count == nil || *got.Count != count)) {
			t.Fatalf("unexpected %s day: %+v", status, got)
		}
	}
	reactions := read("reactions", bounds[1], bounds[0], bounds[0])
	verifyDay(reactions.Days[0], "covered", 1)
	verifyDay(reactions.Days[1], "observed", 1)
	verifyDay(reactions.Days[2], "covered", 1)
	if len(reactions.Works) != 1 || reactions.Works[0].ID != "article" || reactions.Works[0].At >= bounds[0] {
		t.Fatalf("missing older article behind selected day: %+v", reactions.Works)
	}
	verifyDay(read("reactions", bounds[1], bounds[1], 0).Days[0], "unavailable", -1)
	verifyDay(read("replies", bounds[0], bounds[0], bounds[0]).Days[0], "covered", 1)
	verifyDay(read("replies", bounds[0], bounds[0], 0).Days[1], "pending", -1)
	verifyDay(read("replies", bounds[0], bounds[0], bounds[0]).Days[1], "covered", 0)
	verifyDay(read("reposts", bounds[1], bounds[0], bounds[0]).Days[1], "covered", 1)
	verifyDay(read("zaps", bounds[0], bounds[0], bounds[0]).Days[0], "covered", 1)
	verifyDay(read("sats", bounds[0], bounds[0], bounds[0]).Days[0], "covered", 25)
	if _, err := pool.Exec(ctx, `DELETE FROM reaction_events WHERE event_id='a'`); err != nil {
		t.Fatal(err)
	}
	corrected := read("reactions", bounds[0], bounds[0], bounds[0])
	verifyDay(corrected.Days[0], "covered", 0)
	if len(corrected.Works) != 0 {
		t.Fatal("deleted reaction still contributes to the selected day")
	}
}
