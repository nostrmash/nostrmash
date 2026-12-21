package api

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func directLookupContext(r *http.Request, surface readmodel.FallbackSurface) context.Context {
	// These are client hints for aggregate metrics. They carry no identity or trust.
	agent := strings.ToLower(strings.TrimSpace(r.UserAgent()))
	caller := "other"
	switch {
	case r.Header.Get("X-NostrMash-Client") == "web":
		caller = "nostrmash_web"
	case strings.HasPrefix(agent, "mozilla/") || r.Header.Get("Sec-Fetch-Mode") != "":
		caller = "browser"
	case strings.HasPrefix(agent, "curl/"), strings.HasPrefix(agent, "go-http-client/"),
		strings.HasPrefix(agent, "python-requests/"):
		caller = "http_client"
	case agent == "":
		caller = "unspecified"
	}
	return readmodel.WithDirectLookup(readmodel.WithLookupOrigin(r.Context(), readmodel.LookupOriginNative), surface, caller)
}

func writeDirectLookupUnavailable(w http.ResponseWriter, r *http.Request, err error, notFoundMessage string) bool {
	if !errors.Is(err, readmodel.ErrDirectLookupUnavailable) {
		return false
	}
	w.Header().Set("Cache-Control", "no-store")
	if r.URL.Query().Get("lookup_status") == "explicit" {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "lookup_unavailable", "relay lookup temporarily unavailable")
	} else {
		writeError(r.Context(), w, http.StatusNotFound, "not_found", notFoundMessage)
	}
	return true
}
