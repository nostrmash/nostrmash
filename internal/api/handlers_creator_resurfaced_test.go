package api

import (
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorResurfacedGroupsReplyAndQuoteEvidence(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "resurfaced conversations"), "creator_resurfaced")
	const setup = `
	CREATE TABLE events(id text,pubkey text,kind int,created_at bigint,content text,compact_reply boolean DEFAULT false);
	CREATE TABLE thread_edges(child_event_id text,parent_event_id text);
	CREATE TABLE reply_count_contributions(source_event_id text,target_event_id text,source_created_at bigint,source_pubkey text,target_pubkey text);
	CREATE TABLE quote_contributions(source_event_id text,target_event_id text,target_address text);
	CREATE TABLE replaceable_state(event_id text,kind int,pubkey text,d_tag text);
	INSERT INTO events VALUES
	  ('article','author',30023,400,'Earlier article',false),('note','author',1,101,'Earlier note',false),
	  ('same-window','author',1,1000,'New note',false),('other-note','other',1,102,'Foreign',false),
	  ('author-branch','author',1,120,'Author reply in foreign thread',false),
	  ('a','reader-a',1,1000,'Reply and quote',false),('b','reader-b',1,1020,'Reply',false),
	  ('c','reader-a',1,1030,'Another reply',false),('d','reader-c',1,1040,'Only quotes',false),
	  ('e','reader-d',1,1050,'New note quote',false),('f','reader-f',1,1060,'Branch quote',false),
	  ('g','author',1,1070,'Self promotion',false),('end','reader-end',1,1400,'Too late',false);
	INSERT INTO replaceable_state VALUES ('article',30023,'author','story');
	INSERT INTO thread_edges VALUES ('author-branch','other-note'),('a','article'),('b','article'),('c','article'),('g','article');
	INSERT INTO reply_count_contributions VALUES ('a','article',1000,'reader-a','author'),
	  ('b','article',1020,'reader-b','author'),('c','article',1030,'reader-a','author'),('g','article',1070,'author','author');
	INSERT INTO quote_contributions VALUES ('a','article',''),('a','','30023:author:story'),
	  ('d','note',''),('d','other-note',''),('e','same-window',''),('f','author-branch',''),
	  ('g','article',''),('end','article','');`
	if _, err := pool.Exec(ctx, setup); err != nil {
		t.Fatal(err)
	}
	h := Handlers{pool: pool}
	out, err := h.readCreatorResurfaced(ctx, "author", 1000, 1400, 950, time.Unix(1500, 0).UTC())
	if err != nil || len(out.Works) != 2 || out.Scanned != 2 || out.Truncated || out.Status != "observed" {
		t.Fatalf("unexpected result: %+v %v", out, err)
	}
	work := out.Works[0]
	if work.ID != "article" || work.Replies != 3 || work.Quotes != 1 || work.Events != 3 || work.Actors != 2 || len(work.Samples) != 3 {
		t.Fatalf("unexpected article evidence: %+v", work)
	}
	if sample := work.Samples[2]; sample.ID != "a" || !sample.Reply || !sample.Quote {
		t.Fatalf("expected one signed event to be marked as reply and quote: %+v", sample)
	}
	if work := out.Works[1]; work.ID != "note" || work.Replies != 0 || work.Quotes != 1 || work.Actors != 1 {
		t.Fatalf("unexpected quote-only note: %+v", work)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM events WHERE id='a'`); err != nil {
		t.Fatal(err)
	}
	out, err = h.readCreatorResurfaced(ctx, "author", 1000, 1400, 950, time.Unix(1500, 0).UTC())
	if err != nil || len(out.Works) != 2 || out.Works[0].ID != "article" || out.Works[0].Replies != 2 || out.Works[0].Quotes != 0 || out.Works[0].Actors != 2 {
		t.Fatalf("removed source still affects the story: %+v %v", out, err)
	}
	expired, err := h.readCreatorResurfaced(ctx, "author", 1000, 1400, 1001, time.Unix(1500, 0).UTC())
	if err != nil || expired.Status != "unavailable" || len(expired.Works) != 0 {
		t.Fatalf("expired interval should not show a measured zero: %+v %v", expired, err)
	}
}
