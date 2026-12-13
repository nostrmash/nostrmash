package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCreatorFollowerActivityAcceptsIanaTimezone(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "/?timezone=Europe%2FRiga", nil)
	request.SetPathValue("pubkey", strings.Repeat("a", 64))
	response := httptest.NewRecorder()
	// With no DB pool, a validated request reaches the service availability check.
	(Handlers{}).GetCreatorFollowerActivity(response, request)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("valid local timezone failed validation: HTTP %d: %s", response.Code, response.Body)
	}
}
