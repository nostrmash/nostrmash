package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/openapitest"
)

func TestHandlerContractsMatchOpenAPI(t *testing.T) {
	doc := openapitest.Document(t)

	t.Run("events batch success", func(t *testing.T) {
		handlers := mustNewHandlers(t, fakeEventReader{
			getEventRawsByIDs: func(_ context.Context, ids []string) (map[string]json.RawMessage, error) {
				return map[string]json.RawMessage{
					ids[0]: json.RawMessage(`{"id":"` + ids[0] + `","kind":1}`),
				}, nil
			},
		}, 10)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/events/batch", strings.NewReader(`{"ids":["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"]}`))
		rec := httptest.NewRecorder()
		handlers.BatchGetEvents(rec, req)
		payload := decodeContractJSON(t, rec, http.StatusOK)
		openapitest.ValidateResponse(t, doc, "post", "/api/v1/events/batch", payload)
		body := payload.(map[string]any)
		if _, present := body["degraded"]; present {
			t.Fatalf("successful batch must omit degraded, got %#v", body)
		}
	})

	t.Run("events batch degraded", func(t *testing.T) {
		handlers := mustNewHandlers(t, fakeEventReader{
			getEventRawsByIDs: func(_ context.Context, _ []string) (map[string]json.RawMessage, error) {
				return nil, errors.New("db timeout")
			},
		}, 10)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/events/batch", strings.NewReader(`{"ids":["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]}`))
		rec := httptest.NewRecorder()
		handlers.BatchGetEvents(rec, req)
		payload := decodeContractJSON(t, rec, http.StatusOK)
		openapitest.ValidateResponse(t, doc, "post", "/api/v1/events/batch", payload)
		body := payload.(map[string]any)
		if body["degraded"] != true {
			t.Fatalf("failed batch must set degraded, got %#v", body)
		}
	})

	t.Run("event counts omit zero quotes", func(t *testing.T) {
		handlers := mustNewHandlers(t, fakeEventReader{
			getEventCountsFn: func(_ context.Context, id string) (store.EventCounts, error) {
				return store.EventCounts{EventID: id, ReplyCount: 0, Consistency: "eventual"}, nil
			},
		}, 10)
		mux := http.NewServeMux()
		mux.HandleFunc("GET /api/v1/events/{id}/counts", handlers.GetEventCounts)
		req := httptest.NewRequest(http.MethodGet, "/api/v1/events/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/counts", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		payload := decodeContractJSON(t, rec, http.StatusOK)
		openapitest.ValidateResponse(t, doc, "get", "/api/v1/events/{id}/counts", payload)
		body := payload.(map[string]any)
		if body["reply_count"] != float64(0) {
			t.Fatalf("authoritative zero reply_count missing: %#v", body)
		}
		if _, present := body["quote_count"]; present {
			t.Fatalf("zero quote_count must be omitted, got %#v", body)
		}
	})

	t.Run("event seen-on", func(t *testing.T) {
		handlers := mustNewHandlers(t, fakeEventReader{
			getEventSeenOnByID: func(_ context.Context, id string) ([]model.EventRelay, error) {
				return []model.EventRelay{
					{EventID: id, RelayURL: "wss://relay.example", SeenAt: time.Date(2026, 10, 26, 11, 0, 0, 0, time.UTC)},
				}, nil
			},
		}, 10)
		mux := http.NewServeMux()
		mux.HandleFunc("GET /api/v1/events/{id}/seen-on", handlers.GetEventSeenOn)
		req := httptest.NewRequest(http.MethodGet, "/api/v1/events/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/seen-on", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		payload := decodeContractJSON(t, rec, http.StatusOK)
		openapitest.ValidateResponse(t, doc, "get", "/api/v1/events/{id}/seen-on", payload)
	})

	t.Run("error envelope", func(t *testing.T) {
		handlers := mustNewHandlers(t, fakeEventReader{}, 10)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/events/batch", strings.NewReader(`{"ids":[]}`))
		req.Header.Set("X-Request-ID", "req_contract")
		rec := httptest.NewRecorder()
		WithRequestID(http.HandlerFunc(handlers.BatchGetEvents)).ServeHTTP(rec, req)
		payload := decodeContractJSON(t, rec, http.StatusBadRequest)
		openapitest.ValidateStatusResponse(t, doc, "post", "/api/v1/events/batch", "400", payload)
		body := payload.(map[string]any)
		errBody := body["error"].(map[string]any)
		if errBody["request_id"] != "req_contract" {
			t.Fatalf("error envelope request_id = %#v", errBody["request_id"])
		}
	})
}

func TestBatchNoteCountsHandlerMatchesOpenAPI(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "batch note counts contract"), "notecountscontract")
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
	h, err := NewHandlersWithOptions(store.NewPostgresStore(pool), HandlersOptions{Pool: pool})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(batchEventsRequest{IDs: []string{note, quiet, missing}})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	h.BatchGetNoteCounts(rec, httptest.NewRequest(http.MethodPost, "/api/v1/events/batch/counts", strings.NewReader(string(payload))))
	body := decodeContractJSON(t, rec, http.StatusOK)
	openapitest.ValidateResponse(t, openapitest.Document(t), "post", "/api/v1/events/batch/counts", body)
	items := body.(map[string]any)["items"].([]any)
	available := items[1].(map[string]any)
	counts := available["counts"].(map[string]any)
	if counts["quote_count"] != float64(0) || counts["reaction_count"] != float64(0) {
		t.Fatalf("available zero counts must be present: %#v", available)
	}
	missingItem := items[2].(map[string]any)
	if _, present := missingItem["counts"]; present {
		t.Fatalf("missing item must omit counts: %#v", missingItem)
	}
}

func TestWeeklyAnalyticsHandlerMatchesOpenAPI(t *testing.T) {
	t.Setenv("ANALYTICS_WEEKLY_COVERAGE_START", "")
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "weekly analytics contract"), "weeklycontract")
	if _, err := pool.Exec(ctx, weeklyEvidenceTestSchema); err != nil {
		t.Fatal(err)
	}
	end := time.Now().UTC().Add(-30 * time.Minute).Truncate(time.Second)
	start := end.Add(-7 * 24 * time.Hour)
	pubkey := strings.Repeat("f", 64)
	h := Handlers{pool: pool}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/authors/{pubkey}/analytics/weekly", h.GetWeeklyAnalytics)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/authors/"+pubkey+"/analytics/weekly?start="+strconv.FormatInt(start.Unix(), 10)+"&end="+strconv.FormatInt(end.Unix(), 10), nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	body := decodeContractJSON(t, rec, http.StatusOK)
	openapitest.ValidateResponse(t, openapitest.Document(t), "get", "/api/v1/authors/{pubkey}/analytics/weekly", body)
	conversations := body.(map[string]any)["conversations"].(map[string]any)
	if conversations["status"] != "pending" || conversations["count"] != nil {
		t.Fatalf("unconfirmed weekly coverage must stay pending with a null count: %#v", conversations)
	}
}

func decodeContractJSON(t *testing.T, rec *httptest.ResponseRecorder, want int) any {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("status %d want %d body=%s", rec.Code, want, rec.Body.String())
	}
	var payload any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	return payload
}
