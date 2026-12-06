package store

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/nostrmash/nostrmash/internal/store/read"
)

func TestConfirmedReplyDisplay(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	exec := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	exec(`
		INSERT INTO events (id,pubkey,kind,content,created_at,sig,raw_json)
		SELECT id, repeat(author,64), kind, body, seq, 'sig',
			jsonb_build_object('id',id,'kind',kind,'content',body,'moderator_confirmed_spam',true)
		FROM (VALUES ('parent','a',1,'parent',0), ('reply','a',1,'  SAmple  ',1),
			('other-author','b',1,'sample',2), ('other-text','a',1,'another',3),
			('comment','a',1111,'sample',4)) v(id,author,kind,body,seq);
		INSERT INTO thread_edges (child_event_id,child_created_at,parent_event_id,derivation_version)
		SELECT id,created_at,'parent',1 FROM events WHERE kind=1 AND id<>'parent';
		INSERT INTO comment_edges (source_event_id,author_pubkey,created_at,parent_event_id,derivation_version)
		SELECT id,pubkey,created_at,'parent',1 FROM events WHERE kind=1111;`)
	s := NewPostgresStore(pool)
	reader := read.New(pool)
	check := func(confirmed bool) {
		t.Helper()
		for _, descending := range []bool{false, true} {
			var cursor *EventOrderCursor
			seen := 0
			for {
				var rows []json.RawMessage
				var err error
				if descending {
					rows, cursor, err = s.GetEventRepliesDescending(ctx, "parent", 1, cursor, 0)
				} else {
					rows, cursor, err = s.GetEventReplies(ctx, "parent", 1, cursor)
				}
				if err != nil || len(rows) != 1 {
					t.Fatalf("reply page: %d rows, %v", len(rows), err)
				}
				var reply struct {
					ID   string
					Flag *bool `json:"moderator_confirmed_spam"`
				}
				if err := json.Unmarshal(rows[0], &reply); err != nil {
					t.Fatal(err)
				}
				want := confirmed && reply.ID == "reply"
				if (reply.Flag != nil) != want || (want && !*reply.Flag) {
					t.Fatalf("unexpected display flag for %s", reply.ID)
				}
				seen++
				if cursor == nil {
					break
				}
				if seen >= 3 {
					t.Fatal("unexpected extra page")
				}
			}
			if seen != 3 {
				t.Fatalf("got %d replies", seen)
			}
		}
		comments, err := reader.GetEventComments(ctx, "parent", 10)
		if err != nil || len(comments) != 1 {
			t.Fatalf("comments: %d rows, %v", len(comments), err)
		}
		var comment map[string]any
		if err := json.Unmarshal(comments[0], &comment); err != nil {
			t.Fatal(err)
		}
		flag, present := comment["moderator_confirmed_spam"]
		if present != confirmed || (confirmed && flag != true) {
			t.Fatalf("unexpected comment display flag: %v", flag)
		}
	}
	check(false)
	exec(`INSERT INTO confirmed_reply_patterns VALUES (repeat('a',64), encode(sha256(convert_to('sample','UTF8')), 'hex'))`)
	check(true)
	exec(`DELETE FROM confirmed_reply_patterns`)
	check(false)
}
