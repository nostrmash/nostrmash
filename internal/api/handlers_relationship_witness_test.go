package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestRelationshipWitnessAuthorizationAndBounds(t *testing.T) {
	const token = "test-dedicated-token"
	const route = "/api/v1/relationships/witnesses/revalidate"
	check := func(handler http.Handler, body, auth string, status int) {
		t.Helper()
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, route, strings.NewReader(body))
		r.Header.Set("Authorization", auth)
		handler.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("status = %d, want %d: %s", w.Code, status, w.Body)
		}
	}
	var off Handlers
	check(off.RelationshipWitnessHandler(), "{}", "", http.StatusNotFound)
	handler := (Handlers{relationshipWitnessToken: token}).RelationshipWitnessHandler()
	check(handler, "{}", "", http.StatusUnauthorized)
	check(handler, "{}", "Bearer wrong", http.StatusUnauthorized)
	check(handler, "{}", "Bearer "+token, http.StatusBadRequest)
	check(handler, `{"witnesses":[],"unknown":true}`, "Bearer "+token, http.StatusBadRequest)
	witness := readmodel.FollowWitness{
		FollowPair:    readmodel.FollowPair{FollowerPubkey: strings.Repeat("a", 64), FollowedPubkey: strings.Repeat("b", 64)},
		SourceEventID: strings.Repeat("c", 64),
		Status:        "present",
	}
	body, err := json.Marshal(map[string][]readmodel.FollowWitness{"witnesses": {witness, witness}})
	if err != nil {
		t.Fatal(err)
	}
	check(handler, string(body), "Bearer "+token, http.StatusBadRequest)
}

func TestMutualCandidateAuthorizationAndCursorBounds(t *testing.T) {
	token := strings.Repeat("q", 24)
	const route = "/api/v1/relationships/mutual-candidates"
	check := func(handler http.Handler, body, auth string, status int) {
		t.Helper()
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, route, strings.NewReader(body))
		r.Header.Set("Authorization", auth)
		handler.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("status = %d, want %d: %s", w.Code, status, w.Body)
		}
	}
	var off Handlers
	check(off.MutualCandidateHandler(), "{}", "", http.StatusNotFound)
	handler := (Handlers{relationshipWitnessToken: token}).MutualCandidateHandler()
	check(handler, "{}", "", http.StatusUnauthorized)
	check(handler, `{"owner_pubkey":"short"}`, "Bearer "+token, http.StatusBadRequest)
	check(handler, `{"owner_pubkey":"`+strings.Repeat("a", 64)+`","after":"`+strings.Repeat("b", 64)+`"}`, "Bearer "+token, http.StatusBadRequest)
	check(handler, `{"owner_pubkey":"`+strings.Repeat("a", 2000)+`"}`, "Bearer "+token, http.StatusRequestEntityTooLarge)
}
