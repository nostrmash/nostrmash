package api

import (
	"encoding/json"
	"testing"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorShareWindowAndComparison(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "creator shares"), "creator_share_observations")
	if _, err := pool.Exec(ctx, `
		CREATE TABLE events(id text,pubkey text,kind int,created_at bigint,compact_reply boolean DEFAULT false);
		CREATE TABLE reply_count_contributions(source_event_id text,target_event_id text,source_created_at bigint,source_pubkey text);
		CREATE TABLE thread_edges(child_event_id text,parent_event_id text);
		CREATE TABLE reaction_events(event_id text,target_event_id text,reactor_pubkey text,created_at bigint);
		CREATE TABLE repost_events(event_id text,target_event_id text,reposter_pubkey text,created_at bigint,quote text);
		CREATE TABLE quote_contributions(source_event_id text,target_event_id text);
		CREATE TABLE zap_receipts(zap_receipt_id text,event_id text,receiver_pubkey text,amount_sats bigint,created_at bigint);
		CREATE TABLE follower_gain_events(follower_pubkey text,followed_pubkey text,gained_at bigint);
		CREATE TABLE note_discovery_stats(event_id text,has_video bool default false,has_image bool default false,has_link bool default false);
		INSERT INTO events VALUES ('focus','creator',1,98000,false), ('share','person',6,100000,false), ('later','person2',1,103800,false);
		INSERT INTO events SELECT 'peer-'||i,'creator',1,98000-i*5000,false FROM generate_series(1,13) i;
		INSERT INTO note_discovery_stats SELECT id FROM events WHERE pubkey='creator';
		INSERT INTO repost_events VALUES ('share','focus','person',100000,NULL);
		INSERT INTO quote_contributions VALUES ('later','focus');
		INSERT INTO reaction_events VALUES ('short','share','other',100100),('long','share','other',104000),
		 ('original','focus','other',100500),('before','focus','other',99000),('self','focus','creator',100900),
		 ('future','share','other',190000);
		INSERT INTO reaction_events SELECT 'after-'||i||'-'||n,'peer-'||i,'other',100000-i*5000+600
		 FROM generate_series(1,13) i CROSS JOIN LATERAL generate_series(1,4) n;
		UPDATE note_discovery_stats SET has_image=true WHERE event_id='peer-11';
		INSERT INTO repost_events VALUES ('peer-share','peer-12','someone',39600,NULL);
		INSERT INTO reaction_events SELECT 'pace-'||n,'peer-13','other',34200+n FROM generate_series(1,8) n;
		INSERT INTO follower_gain_events VALUES ('new-person','creator',100720);
	`); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		hours     int64
		overlap   bool
		reactions int
	}{
		{1, false, 1},
		{6, true, 2},
	} {
		var owned, limited bool
		var raw json.RawMessage
		if err := pool.QueryRow(ctx, creatorSharesSQL, "creator", "focus", int64(98001), int64(105000), int64(1), int64(190000), tc.hours*3600).Scan(&owned, &limited, &raw); err != nil {
			t.Fatal(err)
		}
		var rows []struct {
			ID           string
			Overlap      bool
			Reactions    int
			Interactions *int
			Followers    *int
		}
		if err := json.Unmarshal(raw, &rows); err != nil {
			t.Fatal(err)
		}
		if !owned || limited || len(rows) != 2 || rows[1].ID != "share" || rows[1].Overlap != tc.overlap || rows[1].Reactions != tc.reactions {
			t.Fatalf("unexpected %dh observations: %s", tc.hours, raw)
		}
		if tc.overlap {
			if rows[1].Interactions != nil || rows[1].Followers != nil {
				t.Fatalf("overlapping shares should suppress downstream counts: %s", raw)
			}
		} else if rows[1].Interactions == nil || *rows[1].Interactions != 1 || rows[1].Followers == nil || *rows[1].Followers != 1 {
			t.Fatalf("expected one later interaction and follow gain: %s", raw)
		}
	}

	var sample int
	var median, upper *float64
	if err := pool.QueryRow(ctx, creatorShareBaselineSQL, "creator", "focus", int64(100000), int64(1), "{[1,190000)}").Scan(&sample, &median, &upper); err != nil {
		t.Fatal(err)
	}
	if sample != 10 || median == nil || *median != 4 || upper == nil || *upper != 4 {
		t.Fatalf("expected a covered cohort of 10 after excluding unmatched pace, format and overlapping shares")
	}
	if err := pool.QueryRow(ctx, creatorShareBaselineSQL, "creator", "focus", int64(100000), int64(1), "{}").Scan(&sample, &median, &upper); err != nil {
		t.Fatal(err)
	}
	if sample != 0 || median != nil || upper != nil {
		t.Fatalf("comparison must suppress uncovered measurements")
	}
}
