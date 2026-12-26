package api_primal

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestCompatProfileOutcomesPreserveBothNoticeDialects(t *testing.T) {
	key := strings.Repeat("a", 64)
	for _, dialect := range []struct{ mode, notice string }{
		{WSDialectLegacy, "profile fetch failed"},
		{WSDialectPrimalV1, "error"},
	} {
		for _, test := range []struct {
			result string
			err    error
		}{
			{"compatibility_miss", store.ErrNotFound},
			{"policy_miss", readmodel.ErrEventWithheld},
			{"error", errors.New("storage failed")},
			{"canceled", context.Canceled},
		} {
			t.Run(dialect.notice+"/"+test.result, func(t *testing.T) {
				g := mustNewWSGateway(t, fakeEventReader{
					getProfileByPubkey: func(ctx context.Context, _ string) (store.ProfileProjection, error) {
						if readmodel.LookupOriginFrom(ctx) != readmodel.LookupOriginPrimal {
							t.Fatal("lookup bypassed origin attribution")
						}
						return store.ProfileProjection{}, test.err
					},
				}, WSGatewayOptions{Dialect: dialect.mode, MaxReqPerMinute: 1})
				filter := map[string]any{"cache": []any{"user_profile", map[string]any{"pubkey": key}}}
				session := newWSConnSession(t.Context(), g, nil, "")
				if err := session.handleREQFrame("profile", []any{filter}); err != nil {
					t.Fatal(err)
				}
				requireQueuedFrame(t, session, `["NOTICE","profile","`+dialect.notice+`"]`)
				requireQueuedFrame(t, session, `["EOSE","profile"]`)
				if err := session.handleREQFrame("limited", []any{filter}); err != nil {
					t.Fatal(err)
				}
				requireQueuedFrame(t, session, `["NOTICE","limited","rate limit exceeded"]`)
				requireQueuedFrame(t, session, `["EOSE","limited"]`)
				scrape := httptest.NewRecorder()
				metrics.Handler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
				for _, line := range []string{
					`nostrmash_primal_ws_requests_total{dialect="` + g.dialectLabel() + `",funcall="user_profile",outcome="` + test.result + `",request_kind="user_profile"}`,
					`nostrmash_primal_ws_req_lifecycle_total{dialect="` + g.dialectLabel() + `",result="dispatch",stage="routing"}`,
					`nostrmash_primal_ws_req_lifecycle_total{dialect="` + g.dialectLabel() + `",result="rate_limited",stage="routing"}`,
				} {
					if !strings.Contains(scrape.Body.String(), line+" ") {
						t.Errorf("missing outcome series %s", line)
					}
				}
			})
		}
	}
}

func requireQueuedFrame(t *testing.T, session *wsConnSession, expected string) {
	t.Helper()
	select {
	case frame := <-session.writeQueue:
		if string(frame.payload) != expected {
			t.Fatalf("frame = %s, expected %s", frame.payload, expected)
		}
	default:
		t.Fatalf("no frame queued, expected %s", expected)
	}
}
