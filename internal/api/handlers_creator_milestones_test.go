package api

import (
	"os"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorMilestonesKeepFixedCutoffsAndDurableValues(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "creator milestones"), "milestones")
	_, err := pool.Exec(ctx, creatorAgeFixture)
	if err != nil {
		t.Fatal(err)
	}
	migration, err := os.ReadFile("../../migrations/000163_creator_milestones.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(migration)); err != nil {
		t.Fatal(err)
	}
	h := Handlers{pool: pool}
	now := time.Unix(700000, 0).UTC()
	items, err := h.creatorMilestones(ctx, "author", "post", now, 700, 700, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 6 || items[0].EventID != "post" || items[0].Format != "image" || items[0].Hours != 1 ||
		items[0].Replies != 1 || items[0].Reactions != 1 || items[0].Reposts != 1 || items[0].Sats != 20 ||
		items[1].Hours != 24 || items[1].Replies != 2 || items[1].Reactions != 1 ||
		items[2].Hours != 168 || items[2].Reactions != 2 || !items[0].Covered {
		t.Fatalf("unexpected values: %+v", items)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM reply_count_contributions WHERE source_event_id='inside'`); err != nil {
		t.Fatal(err)
	}
	corrected, err := h.creatorMilestones(ctx, "author", "post", now.Add(3*time.Hour), 700, 700, 1)
	if err != nil || len(corrected) != 6 || corrected[0].Replies != 0 || corrected[1].Replies != 1 {
		t.Fatalf("failed correction: %+v %v", corrected, err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM reply_count_contributions; DELETE FROM zap_receipts;`); err != nil {
		t.Fatal(err)
	}
	archive, err := h.creatorMilestones(ctx, "author", "post", now.Add(36*24*time.Hour), 2000, 700, 1)
	if err != nil || len(archive) != 6 || archive[1].Replies != 1 || archive[0].Sats != 20 {
		t.Fatalf("archive no longer matches captured evidence: %+v %v", archive, err)
	}
	foreign, err := h.creatorMilestones(ctx, "other-user", "post", now, 700, 700, 1)
	if err != nil || len(foreign) != 0 {
		t.Fatalf("unowned event produced content: %+v %v", foreign, err)
	}
}

const creatorAgeFixture = `
		CREATE TABLE events (id text PRIMARY KEY, pubkey text, kind integer, created_at bigint, compact_reply boolean NOT NULL DEFAULT false);
		CREATE TABLE thread_edges(child_event_id text);
		CREATE TABLE note_discovery_stats(event_id text PRIMARY KEY, has_video boolean, has_image boolean, has_link boolean);
		CREATE TABLE jobs (status text, created_at timestamptz, job_type text);
		CREATE TABLE reply_count_contributions(source_event_id text,target_event_id text);
		CREATE TABLE reaction_events(target_event_id text,created_at bigint);
		CREATE TABLE repost_events(target_event_id text,created_at bigint);
		CREATE TABLE zap_receipts(event_id text,created_at bigint,amount_sats bigint);
		INSERT INTO events VALUES ('older','author',1,850,false),('post','author',1,1000,false),
		  ('other','someone',1,900,false),('inside','reader',1,1100,false),
		  ('boundary','reader',1,4600,false),('reply','author',1,800,false);
		INSERT INTO thread_edges VALUES ('inside'),('boundary'),('reply');
		INSERT INTO reply_count_contributions VALUES ('inside','post'),('boundary','post');
		INSERT INTO reaction_events VALUES ('post',1001),('post',87400);
		INSERT INTO repost_events VALUES ('post',1500);
		INSERT INTO zap_receipts VALUES ('post',1005,20);
		INSERT INTO note_discovery_stats VALUES ('post',false,true,false);
	`
