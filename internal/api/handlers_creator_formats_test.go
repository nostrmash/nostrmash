package api

import (
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorPollUsesSignedCutoffAndDeclaredSources(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "creator formats"), "creator_formats")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id,pubkey,created_at,kind,sig,content,raw_json) VALUES
		 ('poll','creator',1000,1068,'sig','How often?','{"tags":[["option","weekly","Weekly"],["option","daily","Daily"],["endsAt","1500"],["relay","wss://source.example"]]}'),
		 ('a-old','a',1100,1018,'sig','','{}'),
		 ('a-current','a',1200,1018,'sig','','{}'),
		 ('a-late','a',1501,1018,'sig','','{}'),
		 ('b-other-relay','b',1200,1018,'sig','','{}'),
		 ('c-at-close','c',1500,1018,'sig','','{}'),
		 ('d-early','d',999,1018,'sig','','{}');
		INSERT INTO event_relays (event_id, relay_url, pubkey)
		 SELECT id, CASE WHEN id='b-other-relay' THEN 'wss://other.example' ELSE 'wss://source.example' END, pubkey
		 FROM events WHERE kind=1018;
		INSERT INTO event_tags (event_id,tag_name,tag_index,value_index,value)
		 SELECT id,'e',0,0,'poll' FROM events WHERE kind=1018;
		UPDATE events SET raw_json=jsonb_build_object('tags',jsonb_build_array(
		  jsonb_build_array('e','poll'),
		  jsonb_build_array('response',CASE WHEN id='a-current' THEN 'daily' ELSE 'weekly' END),
		  jsonb_build_array('response','weekly')
		)) WHERE kind=1018;
	`); err != nil {
		t.Fatal(err)
	}
	h := Handlers{pool: pool}
	result, err := h.readCreatorPoll(ctx, "poll", time.Unix(1600, 0).UTC())
	if err != nil || result.Status != "observed" || result.Voters == nil || *result.Voters != 2 || result.EndsAt == nil || *result.EndsAt != 1500 {
		t.Fatalf("unexpected result: %+v %v", result, err)
	}
	if result.Multiple || len(result.Options) != 2 || result.Options[0].Votes != 1 || result.Options[1].Votes != 1 {
		t.Fatalf("cutoff, latest response, relay scope or single-choice policy failed: %+v", result)
	}
	old, err := h.readCreatorPoll(ctx, "poll", time.Unix(1600, 0).UTC().Add(33*24*time.Hour))
	if err != nil || old.Status != "unavailable" || old.Voters != nil {
		t.Fatalf("an expired poll must not produce an indexed zero: %+v %v", old, err)
	}
}
