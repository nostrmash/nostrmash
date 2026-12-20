package query

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/meili"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

type heldoutProfile struct {
	alias, name, about, nip05 string
	raw, qualified, rank      int64
	verified, postgresOnly    bool
}

type heldoutQuery struct {
	query, category, exact string
	relevance              map[string]int
}

// Held out from the Mara fixture and its scoring experiments. These labels
// describe search intent for constructed profiles in several communities.
// They are fixed before evaluating the two candidate retrieval engines.
var heldoutProfiles = []heldoutProfile{
	{alias: "nora", name: "Nóra", about: "Latvian community radio", raw: 160, qualified: 130, rank: 7},
	{alias: "nora-copy", name: "Nóra", about: "Follow exchange", raw: 180000, qualified: 1},
	{alias: "nora-group", name: "Nóra Collective", about: "Events and instruments", raw: 24000, qualified: 11000, rank: 1},
	{alias: "arabic", name: "موج", about: "مجتمع الفن", raw: 140, qualified: 90, rank: 8},
	{alias: "arabic-copy", name: "موج", about: "Bulk reposts", raw: 96000, qualified: 2},
	{alias: "arabic-prefix", name: "موج استوديو", about: "Publishing studio", raw: 28000, qualified: 17000, rank: 2},
	{alias: "japanese", name: "音の庭", about: "独立音楽", raw: 80, qualified: 59, rank: 10},
	{alias: "japanese-copy", name: "音の庭", about: "Follow exchange", raw: 73000, qualified: 1},
	{alias: "japanese-prefix", name: "音の庭ネット", about: "Music group", raw: 800, qualified: 480, rank: 11},
	{alias: "brasil", name: "Maré", about: "Fotografia brasileira", raw: 105, qualified: 78, rank: 12},
	{alias: "brasil-copy", name: "Maré", about: "Follow exchange", raw: 380000, qualified: 2},
	{alias: "brasil-prefix", name: "Maré Cultural", about: "Rio de Janeiro", raw: 3900, qualified: 1220, rank: 4},
	{alias: "lumen-known", name: "Lumen", about: "Experimental video", raw: 44, qualified: 18, rank: 13},
	{alias: "lumen-unranked", name: "Lumen", about: "Poetry workshop", raw: 47, qualified: 18},
	{alias: "lumen-prefix", name: "Lumen Society", about: "Lighting", raw: 60, qualified: 35, rank: 15},
	{alias: "mac", name: "Mākonis", about: "New Latvian artist"},
	{alias: "mac-prefix", name: "Mākonis Studio", about: "Podcast", raw: 2200, qualified: 1200, rank: 5},
	{alias: "verified", name: "Saturn Radio", nip05: "saturn@fixture.invalid", about: "Community host", raw: 90, qualified: 20, rank: 14, verified: true},
	{alias: "unverified", name: "Saturn Giveaway", nip05: "saturn@fixture.invalid", about: "Unrelated claiming account", raw: 400000, qualified: 2400, rank: 3},
	{alias: "hasnip", name: "Polder", nip05: "polder@fixture.invalid", about: "Low Countries publishing", raw: 31, qualified: 22, verified: true},
	{alias: "pg-only", name: "Coro Ígneo", about: "Recent metadata awaiting the search index", raw: 6, qualified: 4, postgresOnly: true},
	{alias: "wave", name: "Ранкова Хвиля", about: "Місцеві радіопередачі", raw: 184, qualified: 83, rank: 20},
	{alias: "wave-volume", name: "Ранкова Хвиля", about: "Automated prize announcements", raw: 97000, qualified: 2},
	{alias: "wave-archive", name: "Ранкова Хвиля Архів", about: "Записи передач", raw: 430, qualified: 165, rank: 21},
	{alias: "alley", name: "골목 지도", about: "동네 산책 지도", raw: 215, qualified: 68, rank: 22},
	{alias: "alley-volume", name: "골목 지도", about: "Daily promotion reposts", raw: 88000, qualified: 1},
	{alias: "alley-archive", name: "골목 지도 기록실", about: "서울 지도 기록", raw: 950, qualified: 530, rank: 23},
	{alias: "anemi", name: "Ανέμη", about: "Ραδιοφωνικές ιστορίες", raw: 77, qualified: 34, rank: 24},
	{alias: "anemi-studio", name: "Ανέμη Εργαστήριο", about: "Ψηφιακή ύφανση", raw: 9350, qualified: 4100, rank: 25},
	{alias: "lodz", name: "Łódź Dźwięki", about: "New field recordings from Łódź"},
	{alias: "lodz-archive", name: "Łódź Dźwięki Archiwum", about: "Regional recording archive", raw: 20400, qualified: 14400, rank: 26},
	{alias: "cairn-poetry", name: "Cairn", about: "Independent poetry group", raw: 850, qualified: 128, rank: 27},
	{alias: "cairn-trails", name: "Cairn", about: "Hiking notes for coastal trails", raw: 290, qualified: 126, rank: 28},
	{alias: "cairn-maps", name: "Cairn Maps", about: "Trail survey maps", raw: 41, qualified: 9},
	{alias: "cairn-volume", name: "Cairn", about: "Promotion channel", raw: 290000, qualified: 4},
	{alias: "tiles", name: "Mosaico", about: "Azulejo conservators", raw: 60, qualified: 32, rank: 29},
	{alias: "quilts", name: "Mosaico", about: "Quilting circle", raw: 60, qualified: 32},
	{alias: "tern-zero", name: "Tern", about: "Coastal survey updates", raw: 14, qualified: 0},
	{alias: "tern-unknown", name: "Tern", about: "New independent nature photographer"},
	{alias: "taller", name: "Taller Vecinal", nip05: "taller@fixture.invalid", about: "Encuadernación comunitaria", raw: 23, qualified: 7, verified: true},
	{alias: "taller-close", name: "Talleres Vecinales", nip05: "talleres@fixture.invalid", about: "Market announcements", raw: 20100, qualified: 11600, rank: 30},
}

func heldoutSearchCases(t *testing.T, keys map[string]string) []heldoutQuery {
	return []heldoutQuery{
		{"Nóra", "accented name", "", map[string]int{"nora": 3, "nora-group": 1}},
		{"موج", "Arabic name", "", map[string]int{"arabic": 3, "arabic-prefix": 1}},
		{"音の庭", "Japanese name", "", map[string]int{"japanese": 3, "japanese-prefix": 1}},
		{"Maré", "Portuguese name", "", map[string]int{"brasil": 3, "brasil-prefix": 1}},
		{"Lumen", "ambiguous name", "", map[string]int{"lumen-known": 3, "lumen-unranked": 2, "lumen-prefix": 1}},
		{"Mākonis", "emerging account", "mac", map[string]int{"mac": 3, "mac-prefix": 1}},
		{"saturn@fixture.invalid", "duplicate NIP-05 claim", "", map[string]int{"verified": 3}},
		{"polder@fixture.invalid", "verified small account", "hasnip", map[string]int{"hasnip": 3}},
		{"Coro Ígneo", "PostgreSQL catch-up", "pg-only", map[string]int{"pg-only": 3}},
		{keys["nora"], "exact pubkey", "nora", map[string]int{"nora": 3}},
		{"nostr:" + mustEncodeNpub(t, keys["mac"]), "exact npub", "mac", map[string]int{"mac": 3}},
		{"Ранкова Хвиля", "Ukrainian multiword title", "", map[string]int{"wave": 3, "wave-archive": 1}},
		{"골목 지도", "Korean multiword title", "", map[string]int{"alley": 3, "alley-archive": 1}},
		{"Ανέμη", "Greek accented name", "anemi", map[string]int{"anemi": 3, "anemi-studio": 1}},
		{"Łódź Dźwięki", "emerging Polish account", "lodz", map[string]int{"lodz": 3, "lodz-archive": 1}},
		{"Cairn", "two legitimate homonyms and inflated raw audience", "", map[string]int{"cairn-poetry": 3, "cairn-trails": 3, "cairn-maps": 1}},
		{"Cairn Maps", "specific name within an ambiguous family", "cairn-maps", map[string]int{"cairn-maps": 3}},
		{"Mosaico", "equally relevant homonyms with different reputation coverage", "", map[string]int{"tiles": 3, "quilts": 3}},
		{"Tern", "known zero and unknown audience", "", map[string]int{"tern-zero": 3, "tern-unknown": 3}},
		{"@taller@fixture.invalid", "small verified identity with a near-match claim", "taller", map[string]int{"taller": 3}},
		{strings.ToUpper(keys["cairn-volume"]), "exact uppercase pubkey for low-qualified account", "cairn-volume", map[string]int{"cairn-volume": 3}},
		{strings.ToUpper(mustEncodeNpub(t, keys["tern-unknown"])), "exact uppercase npub for unassessed account", "tern-unknown", map[string]int{"tern-unknown": 3}},
	}
}

type heldoutQualitySignal struct {
	qualified, rank *int64
	verifiedNIP05   *string
}

func loadHeldoutQuality(ctx context.Context, pool *pgxpool.Pool, keys []string, run int64) (map[string]heldoutQualitySignal, error) {
	// This fixture supplies evidence readiness. The current legacy count is
	// used only as a point-lookup cost proxy for a future qualified projection.
	rows, err := pool.Query(ctx, `
		SELECT p.pubkey, s.trusted_follower_count, t.rank, v.nip05
		FROM profiles_latest p
		LEFT JOIN profile_public_stats s USING(pubkey)
		LEFT JOIN trust_pubkeys_latest t ON t.pubkey=p.pubkey AND t.source_run_id=$2
		LEFT JOIN nip05_verifications v ON v.pubkey=p.pubkey AND v.status='verified'
			AND v.checked_at IS NOT NULL AND lower(v.nip05)=lower(p.nip05)
		WHERE p.pubkey=ANY($1::text[])`, keys, run)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]heldoutQualitySignal, len(keys))
	for rows.Next() {
		var key string
		var signal heldoutQualitySignal
		if err := rows.Scan(&key, &signal.qualified, &signal.rank, &signal.verifiedNIP05); err != nil {
			return nil, err
		}
		out[key] = signal
	}
	return out, rows.Err()
}

type heldoutRankOptions struct {
	qualified, reputation, verifiedIdentity bool
}

func heldoutRank(query string, profiles []Profile, diag *readmodel.SearchDiagnostics, quality map[string]heldoutQualitySignal, opts heldoutRankOptions) []string {
	normalized := normalizeProfileSearchQuery(query)
	type row struct {
		key      string
		verified bool
		tier     int
		rank     *int64
		score    float64
	}
	ordered := make([]row, 0, len(profiles))
	now := time.Now()
	for _, p := range profiles {
		input := profileScoreInput(p)
		if signal, ok := diag.ProfileSignal(p.Pubkey); ok {
			applyProfileSignal(&input, signal)
		}
		signal := quality[p.Pubkey]
		if opts.qualified {
			input.FollowerCount = 0 // Unknown contributes no audience weight in this scoring arm.
			if signal.qualified != nil {
				input.FollowerCount = *signal.qualified
			}
		}
		tier, score := ScoreProfile(normalized.NormalizedQuery, input, now)
		ordered = append(ordered, row{
			key: p.Pubkey, tier: tier, score: score, rank: signal.rank,
			verified: opts.verifiedIdentity && signal.verifiedNIP05 != nil && strings.EqualFold(*signal.verifiedNIP05, normalized.NormalizedQuery),
		})
	}
	slices.SortStableFunc(ordered, func(a, b row) int {
		aExact, bExact := a.key == normalized.CanonicalIdentifier, b.key == normalized.CanonicalIdentifier
		if aExact != bExact {
			if aExact {
				return -1
			}
			return 1
		}
		if a.verified != b.verified {
			if a.verified {
				return -1
			}
			return 1
		}
		if diff := cmp.Compare(a.tier, b.tier); diff != 0 {
			return diff
		}
		if diff := cmp.Compare(b.score, a.score); diff != 0 {
			return diff
		}
		if opts.reputation {
			switch {
			case a.rank != nil && b.rank != nil:
				if diff := cmp.Compare(*a.rank, *b.rank); diff != 0 {
					return diff
				}
			case a.rank != nil:
				return -1
			case b.rank != nil:
				return 1
			}
		}
		return 0
	})
	keys := make([]string, len(ordered))
	for i, item := range ordered {
		keys[i] = item.key
	}
	return keys
}

func heldoutNDCG(order []string, grades map[string]int) float64 {
	ideal := make([]int, 0, len(grades))
	for _, grade := range grades {
		ideal = append(ideal, grade)
	}
	slices.SortFunc(ideal, func(a, b int) int { return cmp.Compare(b, a) })
	var actual, best float64
	for i, key := range order[:min(3, len(order))] {
		actual += (math.Exp2(float64(grades[key])) - 1) / math.Log2(float64(i+2))
	}
	for i, grade := range ideal[:min(3, len(ideal))] {
		best += (math.Exp2(float64(grade)) - 1) / math.Log2(float64(i+2))
	}
	return actual / best
}

type heldoutMeili struct {
	*meili.Searcher
	hits int
}

func (m *heldoutMeili) SearchProfiles(ctx context.Context, q, sort string, limit, offset int) ([]Profile, error) {
	rows, err := m.Searcher.SearchProfiles(ctx, q, sort, limit, offset)
	m.hits = len(rows)
	return rows, err
}

func TestProfileQualityHeldoutPGAndMeili(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "held-out profile search"), "searchheldout")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	var run int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO trust_runs(derivation_name,target_version,status,finished_at) VALUES('fixture',1,'succeeded',now()) RETURNING id
	`).Scan(&run); err != nil {
		t.Fatal(err)
	}
	authorKeys, indexedEvents := seedHeldoutProfiles(t, pool, run)
	cases := heldoutSearchCases(t, authorKeys)
	pg := store.NewPostgresStore(pool)
	evaluate := func(t *testing.T, searcher MeilisearchSearcher, observed *heldoutMeili) {
		svc, err := NewServiceFromStore(pg, ServiceOptions{MeilisearchSearcher: searcher, SearchRankingTrustMode: trustModeOpen})
		if err != nil {
			t.Fatal(err)
		}
		var legacyDCG, rawReplayDCG, rankOnlyDCG, qualifiedDCG, reputationDCG, identityDCG, recall float64
		var rawRankChanges int
		var featureTimes, retrievalTimes []time.Duration
		meiliCases := 0
		for _, trial := range cases {
			searchCtx, diag := readmodel.WithSearchDiagnostics(t.Context())
			start := time.Now()
			results, err := svc.SearchProfiles(searchCtx, ProfileSearchParams{Query: trial.query, Limit: 20})
			retrievalTimes = append(retrievalTimes, time.Since(start))
			if err != nil || len(results) == 0 {
				t.Fatalf("%s: %d profiles (%v)", trial.category, len(results), err)
			}
			if observed != nil && observed.hits > 0 {
				meiliCases++
				if trial.category == "PostgreSQL catch-up" {
					t.Fatal("catch-up case did not exercise the PostgreSQL fallback")
				}
			}
			legacy := make([]string, len(results))
			for i, p := range results {
				legacy[i] = p.Pubkey
			}
			start = time.Now()
			features, err := loadHeldoutQuality(searchCtx, pool, legacy, run)
			featureTimes = append(featureTimes, time.Since(start))
			if err != nil {
				t.Fatal(err)
			}
			rawReplay := heldoutRank(trial.query, results, diag, features, heldoutRankOptions{})
			rankOnly := heldoutRank(trial.query, results, diag, features, heldoutRankOptions{reputation: true})
			qualified := heldoutRank(trial.query, results, diag, features, heldoutRankOptions{qualified: true})
			withReputation := heldoutRank(trial.query, results, diag, features, heldoutRankOptions{qualified: true, reputation: true})
			withIdentity := heldoutRank(trial.query, results, diag, features, heldoutRankOptions{qualified: true, reputation: true, verifiedIdentity: true})
			if !slices.Equal(rawReplay, rankOnly) {
				rawRankChanges++
			}
			relevance := make(map[string]int, len(trial.relevance))
			hits := 0
			for alias, grade := range trial.relevance {
				key := authorKeys[alias]
				relevance[key] = grade
				if slices.Contains(legacy, key) {
					hits++
				}
			}
			recall += float64(hits) / float64(len(relevance))
			if trial.exact != "" {
				key := authorKeys[trial.exact]
				if legacy[0] != key || rawReplay[0] != key || rankOnly[0] != key || qualified[0] != key || withReputation[0] != key || withIdentity[0] != key {
					t.Fatalf("%s exact result displaced in one arm", trial.category)
				}
			}
			if trial.category == "duplicate NIP-05 claim" {
				if legacy[0] != authorKeys["unverified"] || qualified[0] != authorKeys["unverified"] || withIdentity[0] != authorKeys["verified"] {
					t.Fatalf("duplicate NIP-05 fixture did not isolate verification from lexical matching and audience weighting")
				}
			}
			legacyDCG += heldoutNDCG(legacy, relevance)
			rawReplayDCG += heldoutNDCG(rawReplay, relevance)
			rankOnlyDCG += heldoutNDCG(rankOnly, relevance)
			qualifiedDCG += heldoutNDCG(qualified, relevance)
			reputationDCG += heldoutNDCG(withReputation, relevance)
			identityDCG += heldoutNDCG(withIdentity, relevance)
		}
		if observed != nil && meiliCases < len(cases)/2 {
			t.Fatalf("only %d cases had Meilisearch hits", meiliCases)
		}
		if !(identityDCG > qualifiedDCG && qualifiedDCG > legacyDCG) {
			t.Fatalf("legacy=%.3f qualified=%.3f identity=%.3f", legacyDCG, qualifiedDCG, identityDCG)
		}
		slices.Sort(featureTimes)
		slices.Sort(retrievalTimes)
		n := len(cases)
		t.Logf("raw scoring replay NDCG@3 %.3f with reputation tiebreak %.3f; changed order for %d/%d queries",
			rawReplayDCG/float64(n), rankOnlyDCG/float64(n), rawRankChanges, n)
		t.Logf("%d held-out cases, %d Meili hits; candidate recall@20 %.3f, NDCG@3 legacy %.3f qualified %.3f qualified+reputation %.3f qualified+reputation+identity %.3f; median retrieve %v, features %v",
			n, meiliCases, recall/float64(n), legacyDCG/float64(n), qualifiedDCG/float64(n), reputationDCG/float64(n), identityDCG/float64(n), retrievalTimes[n/2], featureTimes[n/2])
		exact, err := NewServiceFromStore(pg, ServiceOptions{MeilisearchSearcher: searcher, SearchVerifiedNIP05Enabled: true})
		if err != nil {
			t.Fatal(err)
		}
		params := ProfileSearchParams{Query: "Saturn@Fixture.Invalid", Limit: 1}
		times := make([]time.Duration, 0, 10)
		var page ProfileSearchPage
		for range cap(times) {
			start := time.Now()
			page, err = exact.SearchProfilesPage(t.Context(), params, false)
			times = append(times, time.Since(start))
			if err != nil || len(page.Profiles) != 1 || page.Profiles[0].Pubkey != authorKeys["verified"] || !page.AfterExact || page.NextOffset != 0 {
				t.Fatalf("verified exact search page: %+v, %v", page, err)
			}
		}
		slices.Sort(times)
		t.Logf("verified exact profile read median %v on %d local trials", times[len(times)/2], len(times))
		results, err := exact.SearchProfiles(t.Context(), params)
		if err != nil || len(results) != 1 || results[0].Pubkey != authorKeys["verified"] {
			t.Fatalf("verified exact shared search: %+v, %v", results, err)
		}
		params.Offset = 1
		page, err = exact.SearchProfilesPage(t.Context(), params, false)
		if err != nil || len(page.Profiles) != 0 || !page.AfterExact || page.NextOffset != 0 {
			t.Fatalf("verified exact search continuation: %+v, %v", page, err)
		}
	}
	t.Run("PostgreSQL", func(t *testing.T) { evaluate(t, nil, nil) })
	t.Run("Meilisearch", func(t *testing.T) {
		client, err := meili.NewClient(meili.Config{Enabled: true, URL: dbtest.MeiliURL(t, "held-out profile search"), MasterKey: dbtest.MeiliMasterKey()})
		if err != nil {
			t.Fatal(err)
		}
		if err := client.EnsureIndexes(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			keys := make([]string, 0, len(authorKeys))
			for _, key := range authorKeys {
				keys = append(keys, key)
			}
			if err := client.DeleteProfileDocuments(cleanup, keys); err != nil {
				t.Errorf("remove held-out profiles from test index: %v", err)
			}
		})
		if err := client.SyncEventsBatch(ctx, pool, indexedEvents); err != nil {
			t.Fatal(err)
		}
		observed := &heldoutMeili{Searcher: meili.NewSearcher(client, pg)}
		evaluate(t, observed, observed)
	})
	t.Run("proof boundaries", func(t *testing.T) {
		const address = "saturn@fixture.invalid"
		if _, err := pool.Exec(ctx, "UPDATE nip05_verifications SET next_check_at=now() WHERE pubkey=$1", authorKeys["verified"]); err != nil {
			t.Fatal(err)
		}
		if _, err := pg.FindVerifiedNIP05Profile(ctx, address); !IsNotFound(err) {
			t.Fatalf("expired proof: %v", err)
		}
		if _, err := pool.Exec(ctx, "UPDATE nip05_verifications SET next_check_at=now()+interval '1 hour' WHERE pubkey=$1", authorKeys["verified"]); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO nip05_verifications(pubkey,nip05,domain,status,checked_at,next_check_at)
			VALUES($1,$2,'fixture.invalid','verified',now(),now()+interval '1 hour')`, authorKeys["unverified"], address); err != nil {
			t.Fatal(err)
		}
		if _, err := pg.FindVerifiedNIP05Profile(ctx, address); err == nil || !strings.Contains(err.Error(), "conflicting") {
			t.Fatalf("ambiguous proof: %v", err)
		}
		if _, err := pool.Exec(ctx, "DELETE FROM nip05_verifications WHERE pubkey=$1", authorKeys["unverified"]); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
			SELECT repeat('0',64),pubkey,metadata_created_at,0,'fixture','{}','{}'
			FROM profiles_latest WHERE pubkey=$1`, authorKeys["verified"]); err != nil {
			t.Fatal(err)
		}
		if _, err := pg.FindVerifiedNIP05Profile(ctx, address); err == nil || !strings.Contains(err.Error(), "projection_pending") {
			t.Fatalf("new equal-timestamp metadata winner: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO profiles_latest(pubkey,metadata_event_id,metadata_created_at,profile_json,derivation_version,nip05)
			SELECT lpad(to_hex(i),64,'0'), metadata_event_id,metadata_created_at,profile_json,1,nip05
			FROM profiles_latest,generate_series(1,33) i WHERE pubkey=$1`, authorKeys["verified"]); err != nil {
			t.Fatal(err)
		}
		if _, err := pg.FindVerifiedNIP05Profile(ctx, address); err == nil || !strings.Contains(err.Error(), "over_budget") {
			t.Fatalf("duplicate claim cap: %v", err)
		}
	})

}

func seedHeldoutProfiles(t *testing.T, pool *pgxpool.Pool, run int64) (map[string]string, []string) {
	t.Helper()
	ctx := t.Context()
	authors, eventIDs := make(map[string]string, len(heldoutProfiles)), make([]string, 0, len(heldoutProfiles))
	now := time.Now().UTC()
	for i, p := range heldoutProfiles {
		key := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprint(now.UnixNano())+p.alias)))
		id := fmt.Sprintf("%x", sha256.Sum256([]byte("event"+key)))
		authors[p.alias] = key
		ts := now.Add(-time.Hour*24).Unix() + int64(i)
		metadata, err := json.Marshal(map[string]string{"name": p.name, "about": p.about, "nip05": p.nip05})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
			VALUES($1,$2,$3,0,'fixture',$4,jsonb_build_object('content',$4::text))`, id, key, ts, string(metadata)); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO profiles_latest(pubkey,metadata_event_id,metadata_created_at,profile_json,derivation_version,name,about,nip05)
			VALUES($1,$2,$3,$4,1,$5,$6,$7)`, key, id, ts, metadata, p.name, p.about, p.nip05); err != nil {
			t.Fatal(err)
		}
		if p.raw > 0 {
			if _, err := pool.Exec(ctx, `
				INSERT INTO profile_public_stats(pubkey,derivation_version,follower_count,trusted_follower_count)
				VALUES($1,1,$2,$3)`, key, p.raw, p.qualified); err != nil {
				t.Fatal(err)
			}
		}
		if p.rank > 0 {
			if _, err := pool.Exec(ctx, `
				INSERT INTO trust_pubkeys_latest(pubkey,rank,source_run_id) VALUES($1,$2,$3)
			`, key, p.rank, run); err != nil {
				t.Fatal(err)
			}
		}
		if p.verified {
			if _, err := pool.Exec(ctx, `
				INSERT INTO nip05_verifications(pubkey,nip05,domain,status,checked_at,next_check_at)
				VALUES($1,$2,'fixture.invalid','verified',now(),now()+interval '1 hour')
			`, key, p.nip05); err != nil {
				t.Fatal(err)
			}
		}
		if !p.postgresOnly {
			eventIDs = append(eventIDs, id)
		}
	}
	return authors, eventIDs
}
