package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestBatchRelationshipsValidation(t *testing.T) {
	h := mustNewHandlers(t, fakeEventReader{}, 2)
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	pair := fmt.Sprintf(`{"follower_pubkey":%q,"followed_pubkey":%q}`, a, b)
	for _, test := range []struct {
		body string
		want int
	}{
		{`{"pairs":[]}`, http.StatusBadRequest},
		{`{"pairs":[` + pair + "," + pair + "," + pair + `]}`, http.StatusBadRequest},
		{strings.ReplaceAll(`{"pairs":[`+pair+`]}`, b, a), http.StatusBadRequest},
		{strings.ReplaceAll(`{"pairs":[`+pair+`]}`, a, strings.ToUpper(a)), http.StatusBadRequest},
		{`{"pairs":[` + pair + `]}`, http.StatusServiceUnavailable},
	} {
		rec := httptest.NewRecorder()
		h.BatchGetRelationships(rec, httptest.NewRequest(http.MethodPost, "/api/v1/relationships/batch", strings.NewReader(test.body)))
		if rec.Code != test.want {
			t.Fatalf("got %d, want %d: %s", rec.Code, test.want, rec.Body.String())
		}
	}
}

func TestBatchRelationshipsLocalWinner(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "relationship evidence"), "followevidence")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	hub, a, b, absent, pending, missing, inconsistent, deleted, whitespace :=
		strings.Repeat("1", 64), strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64), strings.Repeat("e", 64), strings.Repeat("f", 64), strings.Repeat("2", 64), strings.Repeat("3", 64)
	pubAt := int64(1600000000)
	signedList := func(id, key string, tags [][]string, contacts []string, canonical, projected bool) {
		t.Helper()
		rawTags, err := json.Marshal(tags)
		if err != nil {
			t.Fatal(err)
		}
		rawContacts, err := json.Marshal(contacts)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO events (id,pubkey,created_at,kind,sig,content,raw_json,first_seen_at)
			VALUES ($1,$2,$3,3,'invalid fixture signature','',jsonb_build_object('tags',$4::jsonb),now())`, id, key, pubAt, rawTags); err != nil {
			t.Fatal(err)
		}
		if canonical {
			if _, err := pool.Exec(ctx, `
				INSERT INTO replaceable_state (pubkey,kind,d_tag,event_id,created_at,derivation_version)
				VALUES($1,3,'',$2,$3,1)`, key, id, pubAt); err != nil {
				t.Fatal(err)
			}
		}
		if projected {
			if _, err := pool.Exec(ctx, `
				INSERT INTO contact_lists_latest (pubkey,event_id,created_at,contacts_json,derivation_version)
				VALUES($1,$2,$3,$4,1)`, key, id, pubAt, rawContacts); err != nil {
				t.Fatal(err)
			}
		}
	}
	for i, entry := range []struct {
		key       string
		tagTarget string
		contact   string
		edge      bool
		projected bool
	}{
		{hub, b, b, true, true},
		{a, hub, hub, true, true},
		{b, hub, hub, true, true},
		{absent, "", "", false, true},
		{pending, hub, hub, false, false},
		{inconsistent, hub, hub, false, true},
		{deleted, "", "", false, true},
		{whitespace, " " + hub, hub, true, true},
	} {
		id := fmt.Sprintf("%064x", i+20)
		tags, contacts := [][]string{}, []string{}
		if entry.tagTarget != "" {
			tags, contacts = [][]string{{"p", entry.tagTarget, "wss://hint.invalid"}}, []string{entry.contact}
		}
		signedList(id, entry.key, tags, contacts, true, entry.projected)
		if entry.edge {
			if _, err := pool.Exec(ctx, `
				INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
				VALUES($1,$2,$3,$4,1)`, entry.contact, entry.key, id, pubAt); err != nil {
				t.Fatal(err)
			}
		}
	}
	conflict := strings.Repeat("4", 64)
	// Equal timestamps still have a definite conflict when the canonical ID wins the tie.
	signedList(strings.Repeat("e", 64), conflict, [][]string{}, []string{}, false, true)
	signedList(strings.Repeat("d", 64), conflict, [][]string{{"p", hub}}, []string{hub}, true, false)
	deletionID := strings.Repeat("9", 64)
	if _, err := pool.Exec(ctx, `INSERT INTO events (id,pubkey,created_at,kind,sig,content,raw_json) VALUES ($1,$2,$3,5,'fixture','','{}')`, deletionID, deleted, pubAt); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO deletion_addresses (event_id,pubkey,kind,d_tag,created_at) VALUES ($1,$2,3,'',$3)`, deletionID, deleted, pubAt); err != nil {
		t.Fatal(err)
	}
	pairs := []readmodel.FollowPair{
		{FollowerPubkey: a, FollowedPubkey: hub},
		{FollowerPubkey: hub, FollowedPubkey: a},
		{FollowerPubkey: b, FollowedPubkey: hub},
		{FollowerPubkey: hub, FollowedPubkey: b},
		{FollowerPubkey: absent, FollowedPubkey: hub},
		{FollowerPubkey: pending, FollowedPubkey: hub},
		{FollowerPubkey: missing, FollowedPubkey: hub},
		{FollowerPubkey: inconsistent, FollowedPubkey: hub},
		{FollowerPubkey: deleted, FollowedPubkey: hub},
		{FollowerPubkey: whitespace, FollowedPubkey: hub},
		{FollowerPubkey: conflict, FollowedPubkey: hub},
		{FollowerPubkey: a, FollowedPubkey: hub},
	}
	raw, err := json.Marshal(map[string]any{"pairs": pairs})
	if err != nil {
		t.Fatal(err)
	}
	h, err := NewHandlersWithOptions(store.NewPostgresStore(pool), HandlersOptions{Pool: pool})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	h.BatchGetRelationships(rec, httptest.NewRequest(http.MethodPost, "/api/v1/relationships/batch", strings.NewReader(string(raw))))
	if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("got %d: %s", rec.Code, rec.Body.String())
	}
	var out struct {
		Coverage string                     `json:"coverage"`
		AsOf     time.Time                  `json:"as_of"`
		Items    []readmodel.FollowEvidence `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	want := [][2]string{{"present", ""}, {"absent", ""}, {"present", ""}, {"present", ""}, {"absent", ""}, {"unknown", "projection_pending"}, {"unknown", "missing_contact_list"}, {"unknown", "projection_inconsistent"}, {"unknown", "deleted_winner"}, {"unknown", "projection_inconsistent"}, {"unknown", "winner_conflict"}}
	if out.Coverage != "locally_indexed" || out.AsOf.IsZero() || len(out.Items) != len(want) {
		t.Fatalf("unexpected envelope: %+v", out)
	}
	for i, item := range out.Items {
		if item.FollowPair != pairs[i] || item.Status != want[i][0] || item.Reason != want[i][1] {
			t.Fatalf("item %d: %+v, want %v", i, item, want[i])
		}
		if item.Status != "unknown" && (item.SourceEventID == nil || item.PublishedAt == nil || *item.PublishedAt != pubAt || item.FirstIndexedAt == nil) {
			t.Fatalf("missing provenance: %+v", item)
		}
	}

	// Allow the consumer repository to exercise the exact fixture over HTTP.
	// Ordinary tests never listen. The optional server is loopback-only and
	// expires within a minute so an abandoned consumer test releases the DB.
	port := os.Getenv("NOSTRMASH_RELATIONSHIP_TEST_PORT")
	if port == "" {
		return
	}
	listener, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", port))
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/relationships/batch", h.BatchGetRelationships)
	mux.HandleFunc("GET /api/v1/users/{pubkey}/followers", h.GetFollowers)
	mux.HandleFunc("GET /api/v1/users/{pubkey}/mutual-follows", h.GetMutualFollows)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: time.Second}
	expiry := time.AfterFunc(time.Minute, func() {
		shutdown, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	})
	defer expiry.Stop()
	t.Logf("relationship fixture ready at http://%s", listener.Addr())
	if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("serve relationship fixture: %v", err)
	}
}

func TestFollowRosterSnapshotAndLegacyPage(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "relationship roster"), "followroster")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	hub, id := strings.Repeat("a", 64), strings.Repeat("b", 64)
	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id,pubkey,created_at,kind,sig,content,raw_json) VALUES ($1,$2,100,3,'fixture','','{}')`, id, hub); err != nil {
		t.Fatal(err)
	}
	// The hub has 1,001 indexed followers, of which exactly one follows
	// reciprocally. The immutable snapshot reports its cap rather than
	// claiming that the first 1,000 are the complete local follower roster.
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT $1,lpad(to_hex(i),64,'0'),$2,100,1 FROM generate_series(1,1001) AS i
		UNION ALL SELECT lpad(to_hex(1001),64,'0'),$1,$2,100,1`, hub, id); err != nil {
		t.Fatal(err)
	}
	h, err := NewHandlersWithOptions(store.NewPostgresStore(pool), HandlersOptions{Pool: pool})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/users/{pubkey}/followers", h.GetFollowers)
	mux.HandleFunc("GET /api/v1/users/{pubkey}/mutual-follows", h.GetMutualFollows)
	for _, test := range []struct {
		path        string
		want        int
		complete    *bool
		consistency string
	}{
		{"/followers?limit=100", 100, nil, "eventual"},
		{"/followers?snapshot=true", 1000, new(false), "snapshot"},
		{"/mutual-follows?snapshot=true", 1, new(true), "snapshot"},
	} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/users/"+hub+test.path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", test.path, rec.Code, rec.Body.String())
		}
		var out struct {
			Items       []json.RawMessage `json:"items"`
			Pubkeys     []string          `json:"pubkeys"`
			Consistency string            `json:"consistency"`
			Complete    *bool             `json:"complete"`
			NextCursor  string            `json:"next_cursor"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if len(out.Items)+len(out.Pubkeys) != test.want || out.Consistency != test.consistency ||
			(test.complete == nil && (out.Complete != nil || out.NextCursor == "")) ||
			(test.complete != nil && (out.Complete == nil || *out.Complete != *test.complete || out.NextCursor != "")) {
			t.Fatalf("%s: got %d items, consistency %s, complete %v, cursor %q", test.path, len(out.Items)+len(out.Pubkeys), out.Consistency, out.Complete, out.NextCursor)
		}
		if strings.HasPrefix(test.path, "/mutual") && out.Pubkeys[0] != fmt.Sprintf("%064x", 1001) {
			t.Fatalf("unexpected reciprocal member %v", out.Pubkeys)
		}
	}
}
