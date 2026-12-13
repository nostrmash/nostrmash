package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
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

func TestFollowerActivityUsesHourlyProjectionOnlyWhenAligned(t *testing.T) {
	windowStart := time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC).Unix()
	for _, tt := range []struct {
		zone string
		want bool
	}{
		{"Europe/Riga", true},
		{"UTC", true},
		{"Asia/Kathmandu", false},
		{"Australia/Lord_Howe", false},
	} {
		location, err := time.LoadLocation(tt.zone)
		if err != nil {
			t.Fatal(err)
		}
		if got := wholeHourTimezone(location, windowStart, windowStart+28*86400); got != tt.want {
			t.Errorf("%s: hourly alignment = %t, want %t", tt.zone, got, tt.want)
		}
	}
}
