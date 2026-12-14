package api

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestFollowerPostingFallbackKeepsCohortAndDeduplicatesActors(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "creator follower activity"), "creator_follower_fallback")
	if _, err := pool.Exec(ctx, `
		CREATE TABLE follower_edges(followed_pubkey text,follower_pubkey text);
		CREATE TABLE author_hourly_activity(pubkey text,activity_date date,hour_of_day int,post_count int);
		CREATE TABLE reaction_events(event_id text,target_event_id text,reactor_pubkey text,created_at bigint);
		CREATE TABLE repost_events(event_id text,target_event_id text,reposter_pubkey text,created_at bigint);
		CREATE TABLE events(id text,pubkey text,kind int,created_at bigint,compact_reply boolean DEFAULT false);
		INSERT INTO follower_edges SELECT 'creator','reader-'||i FROM generate_series(1,12) i;
		INSERT INTO author_hourly_activity
		 SELECT 'reader-'||i,'2026-11-23'::date + (d*7),7,1
		 FROM generate_series(1,5) i CROSS JOIN generate_series(0,3) d;
		INSERT INTO reaction_events
		 SELECT 'e'||i,'target','reader-'||i,EXTRACT(EPOCH FROM TIMESTAMPTZ '2026-11-23T07:30:00Z')::bigint+(d*7*86400)
		 FROM generate_series(5,6) i CROSS JOIN generate_series(0,3) d;
	`); err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC).Unix()
	bounds := make([]int64, 29)
	for i := range bounds {
		bounds[i] = start + int64(i)*86400
	}
	verified := fmt.Sprintf("{[%d,%d)}", start, bounds[28])
	for _, tc := range []struct {
		interactions bool
		want         int
	}{
		{true, 6}, {false, 5},
	} {
		followers, raw, err := (Handlers{pool: pool}).readFollowerActivity(ctx, "creator", bounds, "UTC", start, verified, bounds[28]+1000, true, tc.interactions)
		if err != nil {
			t.Fatal(err)
		}
		var groups []struct {
			Weekday, Hour, Active, Occurrences int
		}
		if err := json.Unmarshal(raw, &groups); err != nil {
			t.Fatal(err)
		}
		if len(groups) != 56 || followers != 12 || groups[2].Weekday != 1 || groups[2].Hour != 6 ||
			groups[2].Active != tc.want || groups[2].Occurrences != 4 {
			t.Fatalf("unexpected scope (interactions=%t): %s", tc.interactions, raw)
		}
	}

	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges SELECT 'creator','zzz-reader-'||lpad(i::text,3,'0') FROM generate_series(1,300) i;
		INSERT INTO author_hourly_activity
			SELECT 'zzz-reader-'||lpad(i::text,3,'0'),'2026-11-23'::date + (d*7),7,1
			FROM generate_series(280,300) i CROSS JOIN generate_series(0,3) d;
	`); err != nil {
		t.Fatal(err)
	}
	followers, raw, scope, err := (Handlers{pool: pool}).measureFollowerActivity(
		ctx, "creator", bounds, "UTC", start, verified, bounds[28]+1000, true, true, true,
	)
	if err != nil {
		t.Fatal(err)
	}
	var groups []struct{ Active int }
	if err := json.Unmarshal(raw, &groups); err != nil {
		t.Fatal(err)
	}
	size := followerActivitySample(scope, followers)
	if followers != 312 || scope != "posting_sample" || size == nil || *size != 256 ||
		len(groups) != 56 || groups[2].Active != 5 {
		t.Fatalf("posting sample should show the measured subset of the full cohort: %s", raw)
	}
}
