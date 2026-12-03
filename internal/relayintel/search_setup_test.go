package relayintel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestSearchSetupPublicationRejectionIsInconclusive(t *testing.T) {
	for _, reason := range []string{"unsupported: kind 1 publication", "payment required to publish"} {
		t.Run(reason, func(t *testing.T) {
			upgrader := websocket.Upgrader{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer conn.Close()
				var frame []json.RawMessage
				if err := conn.ReadJSON(&frame); err != nil || len(frame) != 2 || string(frame[0]) != `"EVENT"` {
					return
				}
				var event struct {
					ID string `json:"id"`
				}
				if json.Unmarshal(frame[1], &event) == nil {
					_ = conn.WriteJSON([]any{"OK", event.ID, false, reason})
				}
			}))
			defer server.Close()
			state, _, err := newProbeState(strings.Repeat("18", 32), true, 20, time.Hour, false, []string{"127.0.0.1"})
			if err != nil {
				t.Fatal(err)
			}
			result := state.collectSearch(context.Background(), wsURL(server))
			if result.Metric != "inconclusive" || len(result.Writes) != 1 || result.Writes[0].Capability != CapSearch ||
				result.Writes[0].Status != "inconclusive" || !strings.HasPrefix(result.Writes[0].Detail, "publish:") {
				t.Fatalf("publication result leaked into query evidence: %+v", result)
			}
		})
	}
}
