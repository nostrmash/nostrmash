package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/model"
)

func TestModeratedReplyStorage(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	s := NewPostgresStore(pool)
	author := strings.Repeat("a", 64)
	exec := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	check := func(sql string) {
		t.Helper()
		var ok bool
		if err := pool.QueryRow(ctx, sql).Scan(&ok); err != nil || !ok {
			t.Fatalf("%s: %v, %v", sql, ok, err)
		}
	}
	insert := func(id string, kind int, tags [][]string, body string) CanonicalInsertResult {
		t.Helper()
		raw, err := json.Marshal(map[string]any{"id": id, "pubkey": author, "kind": kind, "content": body, "tags": tags, "sig": "signature"})
		if err != nil {
			t.Fatal(err)
		}
		out, err := s.InsertCanonicalEventWithResult(ctx, model.Event{ID: id, Pubkey: author, Kind: kind, Content: body, RawJSON: raw, Sig: "signature", CreatedAt: time.Now().Unix()}, tags, "wss://example.test", time.Now())
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	tags := [][]string{{"e", "parent", "", "reply"}, {"t", "sample"}}
	exec(`INSERT INTO confirmed_reply_patterns VALUES(repeat('a',64),encode(sha256(convert_to('sample','UTF8')),'hex'))`)
	if out := insert("compact", 1, tags, "  Sample  "); !out.EventInserted || !out.SkipRelaySightings {
		t.Fatal(out)
	}
	if out := insert("compact", 1, tags, "  Sample  "); out.EventInserted || !out.SkipRelaySightings {
		t.Fatal(out)
	}
	if out := insert("comment", 1111, [][]string{{"E", "parent"}, {"e", "parent"}}, "sample"); !out.SkipRelaySightings {
		t.Fatal(out)
	}
	check(`SELECT EXISTS(SELECT FROM events WHERE id='compact' AND compact_reply AND raw_json->>'sig'='signature')
  AND EXISTS(SELECT FROM thread_edges WHERE child_event_id='compact' AND parent_event_id='parent')
  AND EXISTS(SELECT FROM comment_edges WHERE source_event_id='comment' AND parent_event_id='parent')
  AND NOT EXISTS(SELECT FROM event_relays) AND NOT EXISTS(SELECT FROM jobs)
  AND NOT EXISTS(SELECT FROM event_tags) AND NOT EXISTS(SELECT FROM search_documents WHERE entity_type='note')`)
	counts, err := s.GetEventCounts(ctx, "parent")
	if err != nil || counts.ReplyCount < 1 {
		t.Fatalf("compact replies must be discoverable from their parent: %+v, %v", counts, err)
	}
	exec(`INSERT INTO spam_accounts VALUES(repeat('a',64))`)
	for i := 0; i < 6; i++ {
		if out := insert(fmt.Sprintf("blocked%d", i), 1, tags, "different"); !out.ReplyBlocked || out.EventInserted {
			t.Fatal(out)
		}
	}
	insert("blocked0", 1, tags, "different")
	if out := insert("original", 1, [][]string{{"e", "parent", "", "mention"}}, "sample"); !out.EventInserted || out.ReplyBlocked || out.SkipRelaySightings {
		t.Fatal(out)
	}
	check(`SELECT NOT EXISTS(SELECT FROM events WHERE id LIKE 'blocked%') AND
  EXISTS(SELECT FROM spam_reply_daily WHERE observations=7 AND jsonb_array_length(samples)=3)`)
	exec(`DELETE FROM spam_accounts; DELETE FROM confirmed_reply_patterns`)
	if out := insert("compact", 1, tags, "  Sample  "); !out.SkipRelaySightings || out.EventInserted {
		t.Fatal(out)
	}
	if out := insert("after", 1, tags, "different"); out.ReplyBlocked || out.SkipRelaySightings || !out.EventInserted {
		t.Fatal(out)
	}
}
