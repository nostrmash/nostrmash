package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/btcsuite/btcd/btcutil/bech32"

	"github.com/nostrmash/nostrmash/internal/query"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestProfileSuggestionReputationUsesFreshPublishedRanks(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "profile suggestion reputation"), "suggest_rank")
	if err := store.Migrate(ctx, pool, "search-suggest-rank"); err != nil {
		t.Fatal(err)
	}
	baseline, preferred, prefix := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	const name, address = "Mosaico Radio", "mosaico@fixture.invalid"
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, profile := range []struct {
		pubkey, id, name, address string
		order                     int64
	}{
		{baseline, "suggest-rank-newest", name, address, 105},
		{preferred, "suggest-rank-ranked", name, address, 104},
		{prefix, "suggest-rank-prefix", name + " Archive", "", 103},
	} {
		metadata, err := json.Marshal(map[string]string{"name": profile.name, "nip05": profile.address})
		if err != nil {
			t.Fatal(err)
		}
		exec(`
			INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
			VALUES($1,$2,$3,0,'fixture',$4,jsonb_build_object('content',$4::text))
		`, profile.id, profile.pubkey, profile.order, string(metadata))
		exec(`
			INSERT INTO profiles_latest(pubkey,metadata_event_id,metadata_created_at,profile_json,derivation_version,name,nip05)
			VALUES($1,$2,$3,$4,1,$5,$6)
		`, profile.pubkey, profile.id, profile.order, metadata, profile.name, profile.address)
	}
	// Raw audience inputs are tied. A deliberately different legacy trusted
	// counter has no authority over the published-reputation tiebreaker.
	exec(`
		INSERT INTO profile_public_stats(pubkey,derivation_version,follower_count,trusted_follower_count) VALUES
			($1,1,17,100000),($2,1,17,0),($3,1,17,0)
	`, baseline, preferred, prefix)
	var current, superseded int64
	for _, dst := range []*int64{&current, &superseded} {
		if err := pool.QueryRow(ctx, `
			INSERT INTO trust_runs(derivation_name,target_version,status,finished_at)
			VALUES('suggest-rank-fixture',1,'succeeded',statement_timestamp()) RETURNING id
		`).Scan(dst); err != nil {
			t.Fatal(err)
		}
	}
	exec(`
		INSERT INTO trust_scores_global(pubkey,score,rank,run_id,derivation_name,target_version) VALUES
			($1,0.8,1,$4,'suggest-rank-fixture',1),($2,0.6,2,$4,'suggest-rank-fixture',1),
			($3,0.2,3,$5,'suggest-rank-fixture',1)
	`, prefix, preferred, baseline, current, superseded)
	pg := store.NewPostgresStore(pool)
	ranks, err := pg.GetFreshPublishedTrustRanks(ctx, []string{baseline, preferred, prefix, strings.Repeat("f", 64)})
	if err != nil || len(ranks) != 2 || ranks[preferred] != 2 || ranks[prefix] != 1 {
		t.Fatalf("current publication ranks = %+v/%v", ranks, err)
	}
	if _, err := pg.GetFreshPublishedTrustRanks(ctx, make([]string, 101)); err == nil {
		t.Fatal("oversized rank lookup was accepted")
	}

	off := mustNewHandlersWithOptions(t, pg, HandlersOptions{QueryOptions: query.ServiceOptions{SearchRankingTrustMode: "open"}})
	on := mustNewHandlersWithOptions(t, pg, HandlersOptions{QueryOptions: query.ServiceOptions{
		SearchRankingTrustMode: "open", ProfileSuggestionReputation: true,
	}})
	read := func(handler http.HandlerFunc, path string) ([]string, string, string) {
		t.Helper()
		res := httptest.NewRecorder()
		handler(res, httptest.NewRequest(http.MethodGet, path, nil))
		var payload struct {
			Profiles []struct {
				Pubkey        string `json:"pubkey"`
				FollowerCount int64  `json:"follower_count"`
			} `json:"profiles"`
			Cursor   string `json:"next_cursor"`
			Degraded bool   `json:"degraded"`
		}
		if err := json.Unmarshal(res.Body.Bytes(), &payload); err != nil || res.Code != http.StatusOK || payload.Degraded {
			t.Fatalf("%s returned %d %s (%v)", path, res.Code, res.Body, err)
		}
		keys := make([]string, 0, len(payload.Profiles))
		for _, profile := range payload.Profiles {
			if profile.FollowerCount != 17 {
				t.Fatalf("%s changed the raw follower count: %+v", path, profile)
			}
			keys = append(keys, profile.Pubkey)
		}
		return keys, res.Header().Get("Cache-Control"), payload.Cursor
	}
	search := "/api/v1/search/suggest?q=" + url.QueryEscape(name) + "&limit=3"
	plain, controlCache, _ := read(off.SearchSuggest, search)
	ranked, rankedCache, _ := read(on.SearchSuggest, search)
	if !slices.Equal(plain, []string{baseline, preferred, prefix}) ||
		!slices.Equal(ranked, []string{preferred, baseline, prefix}) || controlCache == "no-store" || rankedCache != "no-store" {
		t.Fatalf("baseline %v/%q and opt-in %v/%q", plain, controlCache, ranked, rankedCache)
	}
	exec(`INSERT INTO trust_pubkeys_latest(pubkey,min_hops,is_seed,source_run_id) VALUES($1,0,true,$2)`, baseline, superseded)
	preferTrusted := mustNewHandlersWithOptions(t, pg, HandlersOptions{QueryOptions: query.ServiceOptions{
		SearchRankingTrustMode: "prefer_trusted", ProfileSuggestionReputation: true,
	}})
	trustedOrder, _, _ := read(preferTrusted.SearchSuggest, search)
	if !slices.Equal(trustedOrder, plain) {
		t.Fatalf("reputation overrode the configured trust preference: %v, want %v", trustedOrder, plain)
	}
	for _, path := range []string{search + "&sort=latest", "/api/v1/search/suggest?q=" + url.QueryEscape(address)} {
		ordinary, _, _ := read(off.SearchSuggest, path)
		reputation, cache, _ := read(on.SearchSuggest, path)
		if !slices.Equal(ordinary, reputation) || cache == "no-store" {
			t.Fatalf("%s changed protected suggestion order/cache: %v vs %v (%s)", path, ordinary, reputation, cache)
		}
	}
	for _, path := range []string{"/api/v1/search/profiles?q=" + url.QueryEscape(name) + "&limit=1",
		"/api/v1/search/profiles?q=" + url.QueryEscape(name) + "&limit=1&offset=1"} {
		ordinary, _, ordinaryCursor := read(off.SearchProfiles, path)
		reputation, _, reputationCursor := read(on.SearchProfiles, path)
		if len(ordinary) != 1 || !slices.Equal(ordinary, reputation) || ordinaryCursor != reputationCursor {
			t.Fatalf("%s changed profile pagination: %v/%q vs %v/%q", path, ordinary, ordinaryCursor, reputation, reputationCursor)
		}
	}
	words, err := bech32.ConvertBits(bytes.Repeat([]byte{0xaa}, 32), 8, 5, true)
	if err != nil {
		t.Fatal(err)
	}
	npub, err := bech32.Encode("npub", words)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{strings.ToUpper(baseline), strings.ToUpper(npub)} {
		for _, route := range []struct {
			path    string
			handler http.HandlerFunc
		}{{"/api/v1/search/suggest", on.SearchSuggest}, {"/api/v1/search/profiles", on.SearchProfiles}} {
			results, cache, _ := read(route.handler, route.path+"?q="+key+"&limit=1")
			if !slices.Equal(results, []string{baseline}) || cache == "no-store" {
				t.Fatalf("%s %s changed exact identity behavior: %v/%q", route.path, key, results, cache)
			}
		}
	}
	exec(`UPDATE trust_runs SET finished_at=now()-interval '4 hours' WHERE id=$1`, current)
	stale, _, _ := read(on.SearchSuggest, search)
	if !slices.Equal(stale, plain) {
		t.Fatalf("expired publication affected suggestions: %v, want %v", stale, plain)
	}
	exec(`UPDATE trust_runs SET status='running',finished_at=NULL WHERE id=$1`, current)
	building, _, _ := read(on.SearchSuggest, search)
	if !slices.Equal(building, plain) {
		t.Fatalf("unfinished publication affected suggestions: %v, want %v", building, plain)
	}
}
