package api

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorSeriesScope(t *testing.T) {
	now := time.Now().Unix()
	q := url.Values{"lookback_start": {strconv.FormatInt(now-21*86400, 10)}, "start": {strconv.FormatInt(now-7*86400, 10)}, "end": {strconv.FormatInt(now, 10)}, "topic": {" #Nostr "}}
	if _, ok := parseSeriesWindow(q, now); !ok {
		t.Fatal("expected completed period")
	}
	call := func() int {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/series?"+q.Encode(), nil)
		r.SetPathValue("pubkey", strings.Repeat("a", 64))
		w := httptest.NewRecorder()
		(Handlers{}).GetCreatorSeries(w, r)
		return w.Code
	}
	if got := call(); got != http.StatusServiceUnavailable {
		t.Fatalf("valid scope without a database returned %d", got)
	}
	q.Set("topic", "2026")
	if got := call(); got != http.StatusBadRequest {
		t.Fatalf("numeric topic returned %d", got)
	}
	q.Set("topic", "nostr")
	q.Set("end", strconv.FormatInt(now+60, 10))
	if got := call(); got != http.StatusBadRequest {
		t.Fatalf("incomplete interval returned %d", got)
	}
}

func TestCreatorSeriesCountsCoverageAndPrivacy(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "series participation"), "creator_series")
	const fixture = `
	CREATE TABLE events(id text,pubkey text,kind int,created_at bigint,content text,compact_reply boolean DEFAULT false);
	CREATE TABLE reply_count_contributions(source_event_id text,target_event_id text,source_created_at bigint,source_pubkey text,target_pubkey text);
	CREATE TABLE thread_edges(child_event_id text,parent_event_id text);
	CREATE TABLE event_hashtags(event_id text,hashtag text,author_pubkey text);
	CREATE TABLE jobs(status text,created_at timestamptz,job_type text);
	INSERT INTO events VALUES ('older','author',1,20,'Original note',false),('newer','author',1,2100,'Newer note',false),
	 ('branch','author',1,500,'Author reply',false),('other','other',1,10,'Other author',false);
	INSERT INTO event_hashtags VALUES ('older','topic','author'),('newer','topic','author'),('branch','topic','author'),('other','topic','author');
	INSERT INTO thread_edges VALUES ('branch','older');
	INSERT INTO events SELECT 'current-'||i,'person-'||i,1,2000+i,'reply',false FROM generate_series(1,12) i;
	INSERT INTO reply_count_contributions SELECT id,'older',created_at,pubkey,'author' FROM events WHERE id LIKE 'current-%';
	INSERT INTO events SELECT 'other-note-'||i,'person-'||i,1,2200+i,'reply',false FROM generate_series(1,6) i;
	INSERT INTO reply_count_contributions SELECT id,'newer',created_at,pubkey,'author' FROM events WHERE id LIKE 'other-note-%';
	INSERT INTO events SELECT 'earlier-'||i,'person-'||i,1,1000+i,'reply',false FROM generate_series(1,5) i;
	INSERT INTO reply_count_contributions SELECT id,'older',created_at,pubkey,'author' FROM events WHERE id LIKE 'earlier-%';
	INSERT INTO events VALUES ('repeat','person-1',1,2000,'exact start and repeated account',false),('outside','new-person',1,3000,'exact end',false),
	 ('self','author',1,2300,'self reply',false),('compact','new-person',1,2300,'compact reply',true),
	 ('nested','new-person',1,2310,'reply to author reply',false),('foreign','new-person',1,2311,'other author',false);
	INSERT INTO reply_count_contributions VALUES ('repeat','older',2000,'person-1','author'),('outside','older',3000,'new-person','author'),
	 ('self','older',2300,'author','author'),('compact','older',2300,'new-person','author'),('nested','branch',2310,'new-person','author'),
	 ('foreign','other',2311,'new-person','author'),('deleted','older',2312,'new-person','author');
	INSERT INTO thread_edges SELECT source_event_id,target_event_id FROM reply_count_contributions;
	`
	if _, err := pool.Exec(ctx, fixture); err != nil {
		t.Fatal(err)
	}
	h := Handlers{pool: pool}
	period := seriesWindow{1000, 2000, 3000}
	read := func(topic string, retained, covered int64, limit int) creatorSeries {
		t.Helper()
		out, err := h.readCreatorSeries(ctx, "author", topic, period, time.Unix(5000, 0), retained, covered, limit)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	assert := func(v *int64, want int64) {
		t.Helper()
		if v == nil || *v != want {
			t.Fatalf("expected %d, got %v", want, v)
		}
	}
	covered := read("topic", 1000, 1000, 100)
	if covered.Status != "covered" || covered.LookbackStatus != "covered" || covered.Suppressed {
		t.Fatalf("unexpected coverage: %+v", covered)
	}
	assert(covered.Accounts, 12)
	assert(covered.MultipleNotes, 6)
	assert(covered.Returning, 5)
	assert(covered.FirstObserved, 7)
	assert(covered.InstallmentCount, 2)
	if len(covered.Installments) != 2 || covered.Installments[0].ID != "older" || covered.Installments[0].Replies != 13 {
		t.Fatalf("unexpected evidence ranking: %+v", covered.Installments)
	}
	observed := read("topic", 1000, 0, 100)
	assert(observed.MultipleNotes, 6)
	if observed.Status != "observed" || observed.Returning != nil || observed.FirstObserved != nil {
		t.Fatalf("used an unconfirmed lookback: %+v", observed)
	}
	if got := read("topic", 1100, 1000, 100); got.LookbackStatus != "unavailable" || got.Returning != nil || got.Accounts == nil {
		t.Fatalf("used expired history: %+v", got)
	}
	if got := read("topic", 1000, 1000, 10); got.Status != "limited" || got.Accounts != nil || len(got.Installments) != 0 {
		t.Fatalf("released incomplete capped results: %+v", got)
	}
	if got := read("absent", 1000, 0, 100); got.Status != "pending" || got.Accounts != nil {
		t.Fatalf("made a zero claim from incomplete evidence: %+v", got)
	}
	assert(read("absent", 1000, 1000, 100).Accounts, 0)
	if _, err := pool.Exec(ctx, `DELETE FROM events WHERE id='earlier-1'; INSERT INTO jobs VALUES ('pending',to_timestamp(1600),'derive_event_bundle')`); err != nil {
		t.Fatal(err)
	}
	if got := read("topic", 1000, 1000, 100); got.LookbackStatus != "observed" || got.Returning != nil {
		t.Fatalf("used pending lookback: %+v", got)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM jobs`); err != nil {
		t.Fatal(err)
	}
	if got := read("topic", 1000, 1000, 100); got.Returning != nil || got.FirstObserved != nil || got.Suppressed {
		t.Fatalf("did not hide the small split and its complement: %+v", got)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM events WHERE pubkey ~ '^person-([5-9]|1[0-2])$'`); err != nil {
		t.Fatal(err)
	}
	if got := read("topic", 1000, 1000, 100); !got.Suppressed || got.Accounts != nil || got.InstallmentCount != nil || len(got.Installments) != 0 {
		t.Fatalf("did not suppress the small total: %+v", got)
	}
}
