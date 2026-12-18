package relay

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func decodeMessage(frame []byte, subscriptionID string, since int64) (Message, bool) {
	return decodeRelayMessage(frame, subscriptionID, since, nil, nil, nil)
}

func TestDecodeRelayMessage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		frame      string
		wantOK     bool
		wantResult string
	}{
		{
			name:       "valid event envelope",
			frame:      `["EVENT","sub-1",{"id":"abc","kind":1}]`,
			wantOK:     true,
			wantResult: `{"id":"abc","kind":1}`,
		},
		{
			name:       "event envelope with missing payload still forwarded",
			frame:      `["EVENT","sub-1"]`,
			wantOK:     true,
			wantResult: `["EVENT","sub-1"]`,
		},
		{
			name:       "notice envelope ignored",
			frame:      `["NOTICE","hello"]`,
			wantOK:     false,
			wantResult: "",
		},
		{
			name:       "invalid json ignored",
			frame:      `[not-json`,
			wantOK:     false,
			wantResult: "",
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := decodeMessage([]byte(tc.frame), "sub-1", 0)
			if ok != tc.wantOK {
				t.Fatalf("ok mismatch: got %v want %v", ok, tc.wantOK)
			}
			if string(got.Payload) != tc.wantResult {
				t.Fatalf("payload mismatch: got %q want %q", string(got.Payload), tc.wantResult)
			}
		})
	}
}

func TestDecodeStoredEventsBoundaryBelongsToPrimarySubscription(t *testing.T) {
	const since = 1790000000
	message, ok := decodeMessage([]byte(`["EOSE","sub-1"]`), "sub-1", since)
	if !ok || message.StoredEvents == nil || message.StoredEvents.Since != since || message.StoredEvents.SeenAt.IsZero() {
		t.Fatalf("unexpected primary subscription receipt: %+v", message)
	}
	for _, frame := range []string{
		`["EOSE","sub-1-census"]`,
		`["EOSE","another-subscription"]`,
		`["EOSE"]`,
		`["EOSE",42]`,
	} {
		if _, ok := decodeMessage([]byte(frame), "sub-1", since); ok {
			t.Fatalf("accepted unrelated or malformed boundary: %s", frame)
		}
	}
	if _, ok := decodeMessage([]byte(`["EOSE","sub-1"]`), "", since); ok {
		t.Fatal("a completed subscription accepted another acknowledgement")
	}
}

func TestNostrConnectorPreservesStoredEventsBoundaryOrder(t *testing.T) {
	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		var request []any
		if err := conn.ReadJSON(&request); err != nil {
			t.Error(err)
			return
		}
		subscriptionID, ok := request[1].(string)
		if !ok {
			t.Error("did not receive a live subscription")
			return
		}
		for _, frame := range []any{
			[]any{"EOSE", subscriptionID + "-census"},
			[]any{"EVENT", subscriptionID, map[string]string{"id": "stored"}},
			[]any{"EOSE", subscriptionID},
			[]any{"EOSE", subscriptionID},
			[]any{"EVENT", subscriptionID, map[string]string{"id": "live"}},
		} {
			if err := conn.WriteJSON(frame); err != nil {
				t.Error(err)
				return
			}
		}
	}))
	defer server.Close()
	ctx := t.Context()
	conn, err := (NostrConnector{Kinds: []int{1, 7}}).Connect(ctx, "ws"+strings.TrimPrefix(server.URL, "http"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, want := range []string{"stored", "EOSE", "live"} {
		select {
		case message, ok := <-conn.Messages():
			if !ok {
				t.Fatalf("connection closed before %s", want)
			}
			if want == "EOSE" {
				if message.StoredEvents == nil || message.StoredEvents.Since <= 0 {
					t.Fatalf("missing ordered replay boundary: %+v", message)
				}
			} else if string(message.Payload) != fmt.Sprintf(`{"id":%q}`, want) {
				t.Fatalf("got %+v before %s", message, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for %s", want)
		}
	}
}
