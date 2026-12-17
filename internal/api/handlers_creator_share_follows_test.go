package api

import (
	"testing"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorShareFollowSequence(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "creator share follows"), "creator_share_follow_sequence")
	if _, err := pool.Exec(ctx, `
		CREATE TABLE events(id text,pubkey text,kind int,created_at bigint,compact_reply boolean DEFAULT false);
		CREATE TABLE jobs(status text,payload jsonb,job_type text);
		CREATE TABLE reply_count_contributions(source_event_id text,target_event_id text,source_created_at bigint,source_pubkey text);
		CREATE TABLE thread_edges(child_event_id text,parent_event_id text);
		CREATE TABLE reaction_events(event_id text,target_event_id text,reactor_pubkey text,created_at bigint);
		CREATE TABLE repost_events(event_id text,target_event_id text,reposter_pubkey text,created_at bigint,quote text);
		CREATE TABLE quote_contributions(source_event_id text,target_event_id text);
		CREATE TABLE follower_gain_events(
		  follower_pubkey text,followed_pubkey text,gained_at bigint,source_event_id text,prior_list_event_id text,prior_list_created_at bigint
		);
		CREATE FUNCTION relay_intel_deleted(text,integer,text,text,bigint)
		RETURNS bool LANGUAGE sql AS 'SELECT $4 = ''deleted''';
		INSERT INTO reaction_events
		  SELECT 'r'||n,'share','person'||n,10100+n FROM generate_series(1,10) n;
		INSERT INTO reaction_events VALUES ('repeat','share','person1',12000),('author','share','creator',10300),
		  ('self','share','sharer',10300),('after','share','outside',97000);
		INSERT INTO follower_gain_events
		  SELECT 'person'||n,'creator',13000,'winner'||n,'prior'||n,11900 FROM generate_series(1,5) n;
	`); err != nil {
		t.Fatal(err)
	}
	check := func(windows, want string, shown int) {
		t.Helper()
		var status string
		var eligible, followed *int
		err := pool.QueryRow(ctx, creatorShareFollowSequenceSQL, "creator", "share", "sharer", int64(10000), windows).
			Scan(&status, &eligible, &followed)
		if err != nil {
			t.Fatal(err)
		}
		if status != want {
			t.Fatalf("status = %s; want %s", status, want)
		}
		switch want {
		case "covered":
			if eligible == nil || *eligible != 10 || followed == nil || *followed != shown {
				t.Fatalf("unexpected covered counts %v %v", eligible, followed)
			}
		case "split_withheld":
			if eligible == nil || *eligible != 10 || followed != nil {
				t.Fatalf("unexpected withheld counts %v %v", eligible, followed)
			}
		default:
			if eligible != nil || followed != nil {
				t.Fatalf("unavailable status returned counts %v %v", eligible, followed)
			}
		}
	}

	const complete = "{[10000,96400)}"
	check(complete, "covered", 5)
	check("{}", "unconfirmed", 0)
	if _, err := pool.Exec(ctx, `
		INSERT INTO events VALUES ('after','person2',3,13001,false);
		INSERT INTO jobs VALUES ('pending','{"event_id":"after"}','project_contact_lists_latest');
	`); err != nil {
		t.Fatal(err)
	}
	check(complete, "unconfirmed", 0)
	if _, err := pool.Exec(ctx, `
		DELETE FROM jobs;
		UPDATE follower_gain_events SET prior_list_created_at=9900 WHERE follower_pubkey='person1';
	`); err != nil {
		t.Fatal(err)
	}
	check(complete, "ordering_unconfirmed", 0)
	if _, err := pool.Exec(ctx, `UPDATE follower_gain_events SET prior_list_created_at=11900,prior_list_event_id='deleted' WHERE follower_pubkey='person1'`); err != nil {
		t.Fatal(err)
	}
	check(complete, "ordering_unconfirmed", 0)
	if _, err := pool.Exec(ctx, `DELETE FROM follower_gain_events WHERE follower_pubkey='person1'`); err != nil {
		t.Fatal(err)
	}
	check(complete, "split_withheld", 0)
	if _, err := pool.Exec(ctx, `TRUNCATE follower_gain_events`); err != nil {
		t.Fatal(err)
	}
	check(complete, "covered", 0)
}
