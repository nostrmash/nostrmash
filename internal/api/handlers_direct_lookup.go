package api

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func directLookupContext(r *http.Request, surface readmodel.FallbackSurface) context.Context {
	return readmodel.WithDirectLookup(readmodel.WithLookupOrigin(r.Context(), readmodel.LookupOriginNative), surface, directLookupCaller(r))
}

func directLookupCaller(r *http.Request) string {
	// These are client hints for aggregate metrics. They carry no identity or trust.
	agent := strings.ToLower(strings.TrimSpace(r.UserAgent()))
	switch {
	case r.Header.Get("X-NostrMash-Client") == "web":
		return "nostrmash_web"
	case strings.HasPrefix(agent, "mozilla/") || r.Header.Get("Sec-Fetch-Mode") != "":
		return "browser"
	case strings.HasPrefix(agent, "curl/"), strings.HasPrefix(agent, "go-http-client/"),
		strings.HasPrefix(agent, "python-requests/"):
		return "http_client"
	case agent == "":
		return "unspecified"
	default:
		return "other"
	}
}

// At ingress no matched route exists yet. Attribute only
// the native primary GET route shapes without exposing requested IDs.
func directLookupShape(r *http.Request) readmodel.FallbackSurface {
	if r.Method != http.MethodGet {
		return ""
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/api/v1/")
	if !ok {
		return ""
	}
	resource, target, _ := strings.Cut(path, "/")
	id, suffix, hasSuffix := strings.Cut(target, "/")
	if id == "" {
		return ""
	}
	var surface readmodel.FallbackSurface
	switch {
	case resource == "threads" && !hasSuffix:
		surface = readmodel.FallbackThreadFocus
	case resource == "events" && !hasSuffix:
		surface = readmodel.FallbackEventByID
	case resource == "profiles" && !hasSuffix:
		surface = readmodel.FallbackProfileByPubkey
	case resource == "notes" && suffix == "summary":
		surface = readmodel.FallbackNoteSummary
	case resource == "users" && suffix == "summary":
		surface = readmodel.FallbackProfileSummary
	default:
		return ""
	}
	return surface
}

func recordDirectLookupHTTPRejection(w http.ResponseWriter, r *http.Request, reason string) {
	surface := directLookupShape(r)
	if surface == "" {
		return
	}
	terminal := reason
	if reason == "public_read_rate_limit" {
		terminal = "rate_limit"
	}
	markDirectOutcome(w, terminal)
	metrics.IncDirectLookupHTTPRejection(string(surface), directLookupCaller(r), reason)
}

func writeDirectLookupUnavailable(w http.ResponseWriter, r *http.Request, err error, notFoundMessage string) bool {
	if !errors.Is(err, readmodel.ErrDirectLookupUnavailable) {
		return false
	}
	w.Header().Set("Cache-Control", "no-store")
	if r.URL.Query().Get("lookup_status") == "explicit" {
		markDirectOutcome(w, "explicit_unavailable")
		writeError(r.Context(), w, http.StatusServiceUnavailable, "lookup_unavailable", "relay lookup temporarily unavailable")
	} else {
		markDirectOutcome(w, "compatibility_unavailable")
		writeError(r.Context(), w, http.StatusNotFound, "not_found", notFoundMessage)
	}
	return true
}
