package query

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestAuthorVisibilityFailureKeepsLocalAndDoesNotRetry(t *testing.T) {
	const key = "author"
	calls := 0
	svc := mustNewServiceWithOptions(t, authorEventsFakeReader{
		getAuthorRecentEventsFn: func(context.Context, string, int) ([]json.RawMessage, error) {
			return []json.RawMessage{authorEventJSON("local", key, 100)}, nil
		},
	}, ServiceOptions{
		FallbackFetchMaxAttempts: 3, FallbackAuthorEventsMinResults: 5,
		FallbackReader: fakeAuthorEventsFallbackReader{fetchEventsByAuthorFn: func(context.Context, string, []int, int) ([]json.RawMessage, error) {
			calls++
			return []json.RawMessage{authorEventJSON("relay", key, 200)}, readmodel.ErrAuthorVisibilityUnavailable
		}},
	})
	got, err := svc.GetAuthorEvents(t.Context(), key, 20)
	if err != nil || calls != 1 || len(got) != 1 || decodeTestEventIDs(t, got)[0] != "local" {
		t.Fatalf("attempts=%d rows=%d err=%v", calls, len(got), err)
	}
}
