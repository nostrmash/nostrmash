package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestBatchNoteCountsMatchesNoteSummary(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "batch note counts"), "notecountsbatch")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	note, quiet, missing, author := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64)
	indexedAt := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id,pubkey,created_at,kind,sig,content,raw_json,first_seen_at)
		SELECT id,$1::text,$2::bigint,1,'sig','hello',jsonb_build_object('id',id,'pubkey',$1::text,'created_at',$2::bigint,'kind',1,'content','hello','tags',jsonb_build_array()),$3
		FROM unnest($4::text[]) AS u(id)`, author, indexedAt.Unix(), indexedAt, []string{note, quiet}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO reaction_counts(event_id,count,derivation_version) VALUES ($1,6,1)`, note); err != nil {
		t.Fatal(err)
	}

	h, err := NewHandlersWithOptions(store.NewPostgresStore(pool), HandlersOptions{Pool: pool})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/events/batch/counts", h.BatchGetNoteCounts)
	mux.HandleFunc("GET /api/v1/notes/{event_id}/summary", h.GetNoteSummary)
	read := func(method, path, body string, dst any) {
		t.Helper()
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
		if rec.Code != 200 {
			t.Fatalf("%s %s: %d %s", method, path, rec.Code, rec.Body.String())
		}
		if err := json.Unmarshal(rec.Body.Bytes(), dst); err != nil {
			t.Fatal(err)
		}
	}
	var batch struct {
		Measurement analyticsMeasurement `json:"measurement"`
		MeasuredAt  time.Time            `json:"measured_at"`
		Items       []struct {
			EventID        string           `json:"event_id"`
			Status         string           `json:"status"`
			FirstIndexedAt time.Time        `json:"first_indexed_at"`
			Counts         map[string]int64 `json:"counts"`
		} `json:"items"`
	}
	payload, err := json.Marshal(batchEventsRequest{IDs: []string{note, quiet, missing, note}})
	if err != nil {
		t.Fatal(err)
	}
	read("POST", "/api/v1/events/batch/counts", string(payload), &batch)
	if batch.Measurement != metricMeasurement(noteCountsProjectionVersion) || batch.MeasuredAt.Before(indexedAt) || len(batch.Items) != 3 {
		t.Fatalf("invalid measurement envelope: %+v", batch)
	}
	for i, id := range []string{note, quiet} {
		var single struct {
			Counts map[string]json.RawMessage `json:"counts"`
		}
		read("GET", "/api/v1/notes/"+id+"/summary?include_activity=false", "", &single)
		item := batch.Items[i]
		if item.EventID != id || item.Status != "available" || !item.FirstIndexedAt.Equal(indexedAt) {
			t.Fatalf("invalid result: %+v", item)
		}
		for _, key := range []string{"reply_count", "reaction_count", "repost_count", "zap_count", "zap_msats"} {
			value, ok := item.Counts[key]
			var want int64
			if err := json.Unmarshal(single.Counts[key], &want); err != nil || !ok || value != want {
				t.Fatalf("%s %s: batch %d present=%v, summary %s", id, key, value, ok, single.Counts[key])
			}
		}
	}
	if batch.Items[0].Counts["reaction_count"] != 6 || batch.Items[1].Counts["reaction_count"] != 0 || batch.Items[2].EventID != missing || batch.Items[2].Status != "missing" || batch.Items[2].Counts != nil {
		t.Fatalf("zero and missing must stay distinct: %+v", batch.Items)
	}
}
