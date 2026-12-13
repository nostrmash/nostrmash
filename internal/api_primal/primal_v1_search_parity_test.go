package api_primal

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	nativeapi "github.com/nostrmash/nostrmash/internal/api"
	"github.com/nostrmash/nostrmash/internal/query"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type rankedProfileFixtureReader struct {
	fakeEventReader
	signals map[string]readmodel.ProfileSearchSignal
}

func (r rankedProfileFixtureReader) SearchProfileSignals(context.Context, []string) (map[string]readmodel.ProfileSearchSignal, error) {
	return r.signals, nil
}

type rankedProfileFixtureSearch struct {
	query.MeilisearchSearcher
	profiles []query.Profile
}

func (s rankedProfileFixtureSearch) SearchProfiles(context.Context, string, string, int, int) ([]query.Profile, error) {
	return append([]query.Profile(nil), s.profiles...), nil
}

func TestNativeAndPrimalUserSearchSelectSameProfile(t *testing.T) {
	const name = "港ラジオ"
	low, high := strings.Repeat("a", 64), strings.Repeat("b", 64)
	profileJSON := json.RawMessage(`{"name":"港ラジオ"}`)
	reader := rankedProfileFixtureReader{
		signals: map[string]readmodel.ProfileSearchSignal{
			low:  {Pubkey: low, FollowerCount: 2},
			high: {Pubkey: high, FollowerCount: 2000},
		},
	}
	options := query.ServiceOptions{MeilisearchSearcher: rankedProfileFixtureSearch{
		profiles: []query.Profile{{Pubkey: low, ProfileJSON: profileJSON}, {Pubkey: high, ProfileJSON: profileJSON}},
	}}
	native, err := nativeapi.NewHandlersWithOptions(reader, nativeapi.HandlersOptions{QueryOptions: options})
	if err != nil {
		t.Fatal(err)
	}
	gateway := mustNewWSGateway(t, reader, WSGatewayOptions{QueryOptions: options, Dialect: WSDialectPrimalV1})
	req := httptest.NewRequest(http.MethodGet, "/api/v1/search/profiles?q="+url.QueryEscape(name)+"&limit=1", nil)
	rec := httptest.NewRecorder()
	native.SearchProfiles(rec, req)
	var data struct {
		Profiles []struct {
			Pubkey string `json:"pubkey"`
		} `json:"profiles"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &data); err != nil || rec.Code != http.StatusOK || len(data.Profiles) != 1 || data.Profiles[0].Pubkey != high {
		t.Fatalf("native profile search: %d %s, %v", rec.Code, rec.Body.String(), err)
	}

	for _, ctx := range []context.Context{t.Context(), query.WithSearchDiagnostics(t.Context())} {
		result, err := gateway.primalV1UserSearch(ctx, map[string]any{"query": name, "limit": 1})
		if err != nil || len(result) != 3 {
			t.Fatalf("Primal profile search: %+v, %v", result, err)
		}
		if event, ok := result[0].(map[string]any); !ok || event["pubkey"] != high {
			t.Fatalf("Primal profile survivor: %+v", result[0])
		}
	}
}
