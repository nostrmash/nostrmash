package api

import (
	"testing"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorQuoteParticipationCohort(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "quote participation"), "creator_quote_participation")
	_, err := pool.Exec(ctx, `
		CREATE TABLE events(id text,pubkey text,kind int,created_at bigint,compact_reply boolean DEFAULT false);
		CREATE TABLE reply_count_contributions(source_event_id text,target_event_id text,source_created_at bigint,source_pubkey text);
		CREATE TABLE thread_edges(child_event_id text,parent_event_id text);
		CREATE TABLE reaction_events(event_id text,target_event_id text,reactor_pubkey text,created_at bigint);
		CREATE TABLE repost_events(event_id text,target_event_id text,reposter_pubkey text,created_at bigint,quote text);
		CREATE TABLE quote_contributions(source_event_id text,target_event_id text);
		CREATE TABLE jobs(status text,created_at timestamptz,job_type text);
		INSERT INTO events VALUES ('focus','creator',1,1000,false),('quote','sharer',1,2000,false),('another','creator',1,2020,false);
		INSERT INTO quote_contributions VALUES ('quote','focus');
		INSERT INTO events SELECT 'r'||n,'p'||n,1,2100,false FROM generate_series(1,10) n;
		INSERT INTO reply_count_contributions SELECT 'r'||n,'quote',2100,'p'||n FROM generate_series(1,10) n;
		INSERT INTO thread_edges SELECT 'r'||n,'quote' FROM generate_series(1,10) n;
		INSERT INTO events VALUES ('r-repeat','p6',1,3400,false),('self','creator',1,2100,false),('branch','p11',1,2100,false);
		INSERT INTO reply_count_contributions VALUES ('r-repeat','quote',3400,'p6'),('self','quote',2100,'creator'),('branch','quote',2100,'p11');
		INSERT INTO thread_edges VALUES ('r-repeat','quote'),('self','quote'),('branch','other-branch');
		INSERT INTO reaction_events SELECT 'later'||n,'another','p'||n,2200 FROM generate_series(1,5) n;
		INSERT INTO reaction_events VALUES ('same-post','focus','p6',2300),('late','another','p6',2100+7*86400),('edge','another','p7',2100);
	`)
	if err != nil {
		t.Fatal(err)
	}
	measure := func(relays string, settled int64, source string) (string, *int, *int) {
		t.Helper()
		var status string
		var eligible, engaged *int
		err := pool.QueryRow(ctx, creatorQuoteParticipationSQL, "creator", source, "quote", int64(999), relays, settled).
			Scan(&status, &eligible, &engaged)
		if err != nil {
			t.Fatal(err)
		}
		return status, eligible, engaged
	}
	state, eligible, engaged := measure("{[1000,700000)}", 700000, "focus")
	if state != "covered" || eligible == nil || *eligible != 10 || engaged == nil || *engaged != 5 {
		t.Fatalf("expected five of ten responders, got %s %v %v", state, eligible, engaged)
	}
	for _, test := range []struct {
		coverage, original, status string
		settled                    int64
	}{
		{"{[1000,700000)}", "focus", "pending", 690000},
		{"{[3000,700000)}", "focus", "unconfirmed", 700000},
		{"{[1000,700000)}", "another", "not_found", 700000},
	} {
		if state, e, r := measure(test.coverage, test.settled, test.original); state != test.status || e != nil || r != nil {
			t.Fatalf("expected %s without actor counts, got %s %v %v", test.status, state, e, r)
		}
	}
	if _, err := pool.Exec(ctx, "DELETE FROM reaction_events WHERE event_id='later5'"); err != nil {
		t.Fatal(err)
	}
	state, eligible, engaged = measure("{[1000,700000)}", 700000, "focus")
	if state != "split_withheld" || eligible == nil || *eligible != 10 || engaged != nil {
		t.Fatalf("expected small outcome groups to be withheld, got %s %v %v", state, eligible, engaged)
	}
}
