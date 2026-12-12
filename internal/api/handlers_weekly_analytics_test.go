package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

const weeklyEvidenceTestSchema = `
		CREATE TABLE events (id text PRIMARY KEY, pubkey text, kind integer, content text, compact_reply boolean NOT NULL DEFAULT false);
		CREATE TABLE event_tags(event_id text, tag_name text, value_index integer, value text);
		CREATE TABLE jobs (status text, created_at timestamptz, job_type text);
		CREATE TABLE thread_edges(child_event_id text, parent_event_id text, root_event_id text);
		CREATE TABLE reply_count_contributions(source_event_id text,target_event_id text,target_pubkey text,source_pubkey text,source_created_at bigint);
		CREATE TABLE zap_receipts(zap_receipt_id text,created_at bigint,amount_sats bigint,target_address text,event_id text,receiver_pubkey text);
`

func TestWeeklyAnalyticsRequiresDatabase(t *testing.T) {
	t.Setenv("ANALYTICS_WEEKLY_COVERAGE_START", "")
	w := httptest.NewRecorder()
	(Handlers{}).GetWeeklyAnalytics(w, httptest.NewRequest(http.MethodGet, "/weekly", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("got %d", w.Code)
	}
}

func TestWeeklyAnalyticsIndexedEvidence(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "weekly analytics"), "weekly")
	_, err := pool.Exec(ctx, weeklyEvidenceTestSchema+`
		INSERT INTO events VALUES ('post','author',1,'Photo note',false),('reply','reader',1,'Great photo',false),
		  ('end','reader',1,'Too late',false),('zap','provider',9735,'',false),('note-zap','provider',9735,'',false);
		INSERT INTO thread_edges VALUES ('reply','post','post'),('end','post','post');
		INSERT INTO reply_count_contributions VALUES ('reply','post','author','reader',10),('end','post','author','reader',20);
		INSERT INTO zap_receipts VALUES ('zap',10,20,'',NULL,'author'),('note-zap',19,50,'','post','author');
	`)
	if err != nil {
		t.Fatal(err)
	}
	h := Handlers{pool: pool}
	got, err := h.readWeeklyAnalytics(ctx, "author", 10, 20, 10, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Conversations.Items) != 1 || got.Conversations.Items[0].ID != "reply" || len(got.Support.Items) != 2 ||
		got.Support.Items[0].Target != "work" || got.Support.Items[1].Target != "profile" || len(got.Revision) != 64 || got.Measurement.ProjectionVersion != weeklyEvidenceProjectionVersion ||
		got.Coverage.Support != "indexed_scope_confirmed" {
		t.Fatalf("unexpected evidence: %+v", got)
	}
	observed, err := h.readWeeklyAnalytics(ctx, "author", 10, 20, 10, false)
	if err != nil || observed.Support.Status != "observed" || observed.Conversations.Status != "observed" || observed.Coverage.Support != "coverage_unconfirmed" {
		t.Fatalf("observed %+v %v", observed, err)
	}

	gap, err := h.readWeeklyAnalytics(ctx, "author", 10, 20, 11, true)
	if err != nil || gap.Support.Status != "pending" || gap.Support.Count != nil || gap.Coverage.Support != "outside_retention" {
		t.Fatalf("gap %+v %v", gap, err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO jobs VALUES ('pending', to_timestamp(15), 'project_zap_receipts')`)
	if err != nil {
		t.Fatal(err)
	}
	partial, err := h.readWeeklyAnalytics(ctx, "author", 10, 20, 10, true)
	if err != nil || partial.Support.Status != "observed" || partial.Conversations.Status != "covered" || partial.Coverage.Support != "projection_pending" ||
		partial.Coverage.Conversations != "indexed_scope_confirmed" {
		t.Fatalf("partial %+v %v", partial, err)
	}
	_, err = pool.Exec(ctx, `DELETE FROM jobs`)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := h.readWeeklyAnalytics(ctx, strings.Repeat("a", 64), 10, 20, 10, true)
	if err != nil || empty.Support.Count == nil || *empty.Support.Count != 0 || empty.Support.Items == nil {
		t.Fatalf("known zero %+v %v", empty, err)
	}
	_, err = pool.Exec(ctx, `UPDATE zap_receipts SET amount_sats=51 WHERE zap_receipt_id='note-zap'`)
	if err != nil {
		t.Fatal(err)
	}
	corrected, err := h.readWeeklyAnalytics(ctx, "author", 10, 20, 10, true)
	if err != nil || corrected.Revision == got.Revision {
		t.Fatalf("missing revision correction: %+v %v", corrected, err)
	}
}

func TestWeeklyEvidenceExposesNoTruncatedTotals(t *testing.T) {
	limited := cappedWeeklyEvidence(make([]weeklyReply, weeklyEvidenceLimit+1), true)
	if limited.Status != "limited" || limited.Count != nil || len(limited.Items) != 0 {
		t.Fatalf("unexpected limited response: %+v", limited)
	}
}

func TestWeeklyAnalyticsRejectsMalformedBounds(t *testing.T) {
	t.Setenv("ANALYTICS_WEEKLY_COVERAGE_START", time.Now().Add(-time.Hour).UTC().Format(time.RFC3339))
	w := httptest.NewRecorder()
	h := Handlers{pool: dbtest.SetupSchemaPool(t, t.Context(), dbtest.DatabaseURL(t, "weekly analytics"), "weekly_handler")}
	req := httptest.NewRequest(http.MethodGet, "/weekly?start=1&end=2", nil)
	req.SetPathValue("pubkey", strings.Repeat("a", 64))
	h.GetWeeklyAnalytics(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("got %d", w.Code)
	}
}

func TestWeeklyEvidenceLeavesAnUnconfirmedEmptyIntervalPending(t *testing.T) {
	empty := cappedWeeklyEvidence([]weeklyReply{}, false)
	if empty.Status != "pending" || empty.Count != nil {
		t.Fatalf("unexpected empty response: %+v", empty)
	}
}
