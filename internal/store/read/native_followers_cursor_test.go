package read

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestFollowerPageKeepsEventAndFollowerTies(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "follower cursor ties"), "follower_cursor")
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
		SELECT id, 'fixture-author', ct, 3, '', '', '{}'::jsonb
		FROM (VALUES ('new-time',11), ('d-event',10), ('c-event',10),
		    ('b-event',10), ('old-time',9)) items(id, ct);

		INSERT INTO follower_edges (followed_pubkey, follower_pubkey,
		    source_event_id, contact_list_created_at, derivation_version)
		SELECT 'target', * FROM (VALUES
		    ('newer-time','new-time',11,1), ('newer-event','d-event',10,1),
		    ('a-tie','c-event',10,1), ('b-cursor','c-event',10,1),
		    ('c-tie','c-event',10,1), ('older-event','b-event',10,1),
		    ('older-time','old-time',9,1)) edges;
	`); err != nil {
		t.Fatal(err)
	}
	s := &Read{pool: pool}
	cursor := &readmodel.FollowerCursor{
		ContactListCreatedAt: 10, SourceEventID: "c-event", FollowerPubkey: "b-cursor",
	}
	names := make([]string, 0, 3)
	for page := 0; cursor != nil && page < 3; page++ {
		rows, next, err := s.GetFollowersByPubkeyPage(ctx, "target", 2, cursor)
		if err != nil {
			t.Fatal(err)
		}
		for _, raw := range rows {
			var row struct {
				Follower string `json:"follower_pubkey"`
			}
			if err := json.Unmarshal(raw, &row); err != nil {
				t.Fatal(err)
			}
			names = append(names, row.Follower)
		}
		cursor = next
	}
	if cursor != nil || !slices.Equal(names, []string{"c-tie", "older-event", "older-time"}) {
		t.Fatalf("seek after equal-time cursor: %v, next=%+v", names, cursor)
	}
}
