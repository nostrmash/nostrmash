package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorAccountsRequiresDedicatedToken(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "/", nil)
	response := httptest.NewRecorder()
	(Handlers{}).CreatorAccountsHandler().ServeHTTP(response, request)
	if response.Code != http.StatusNotFound {
		t.Fatalf("unconfigured account rankings returned %d", response.Code)
	}
	protected := (Handlers{creatorAnalyticsToken: "test-token"}).CreatorAccountsHandler()
	response = httptest.NewRecorder()
	protected.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized rankings returned %d", response.Code)
	}
	request.Header.Set("Authorization", "Bearer test-token")
	response = httptest.NewRecorder()
	protected.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("authorized request did not reach scope validation: %d", response.Code)
	}
}

func TestCreatorAccountRanksObservedPublicContributions(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "creator accounts"), "creator_accounts")
	if _, err := pool.Exec(ctx, `
		CREATE TABLE events(id text,pubkey text,kind int,created_at bigint,compact_reply boolean DEFAULT false);
		CREATE TABLE reply_count_contributions(source_event_id text,target_event_id text,source_created_at bigint,source_pubkey text,target_pubkey text);
		CREATE TABLE thread_edges(child_event_id text,parent_event_id text);
		CREATE TABLE reaction_events(event_id text,target_event_id text,target_pubkey text,reactor_pubkey text,created_at bigint);
		CREATE TABLE repost_events(event_id text,target_event_id text,target_pubkey text,reposter_pubkey text,created_at bigint,quote text);
		CREATE TABLE quote_contributions(source_event_id text,target_event_id text);
		CREATE TABLE deletion_events(target_event_id text,deleter_pubkey text);
		CREATE TABLE mute_edges(muter text,muted text);
		INSERT INTO events VALUES ('older','creator',1,20,false),('second','creator',1,1000,false),
		 ('reply','person',1,1002,false),('quote','fan',1,1005,false);
		INSERT INTO reply_count_contributions VALUES ('reply','older',1002,'person','creator'),('reply','older',1002,'person','creator');
		INSERT INTO thread_edges VALUES ('reply','older'),('reply','older');
		INSERT INTO reaction_events VALUES ('react','second','creator','person',90000),('self','second','creator','creator',1000),
		 ('mute','second','creator','muted',1100),('gone','second','creator','reader',1100),('outside','second','creator','reader',10);
		INSERT INTO repost_events VALUES ('share','older','creator','reader',1100,NULL),('quote','older','creator','fan',1005,'quote');
		INSERT INTO quote_contributions VALUES ('quote','older'),('quote','older');
		INSERT INTO mute_edges VALUES ('creator','muted');
		INSERT INTO deletion_events VALUES ('gone','reader');
	`); err != nil {
		t.Fatal(err)
	}
	var total, regular int
	var raw json.RawMessage
	boundaries := []int64{1000, 87400, 173800, 260200, 346600, 433000, 519400, 605800}
	if err := pool.QueryRow(ctx, creatorAccountsSQL, "creator", boundaries).Scan(&total, &regular, &raw); err != nil {
		t.Fatal(err)
	}
	var rows []struct {
		Name, Actor, Event  string
		Works, Days, Quotes int
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatal(err)
	}
	if total != 3 || regular != 1 || len(rows) != 5 || rows[0].Name != "quotes" || rows[0].Quotes != 1 ||
		rows[2].Name != "regular" || rows[2].Actor != "person" || rows[2].Works != 2 || rows[2].Days != 2 ||
		rows[3].Name != "replies" || rows[3].Event != "reply" {
		t.Fatalf("unexpected rankings %s", raw)
	}
}
