package api_primal

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/relaypublish"
	"github.com/nostrmash/nostrmash/internal/store"
)

type broadcastPersister struct {
	outcome CanonicalPublication
	err     error
}

func (p broadcastPersister) PersistCanonical(context.Context, model.Event, [][]string, string) (CanonicalPublication, error) {
	return p.outcome, p.err
}

func TestBroadcastCommitErrorCannotAcknowledgeLocalSuccess(t *testing.T) {
	g := WSGateway{opts: WSGatewayOptions{Persister: broadcastPersister{CanonicalPublicationStored, errors.New("fixture commit failed")}}}
	local := broadcastLocalResult(t, g)
	if local[2] != false {
		t.Fatalf("local commit failure acknowledged: %v", local)
	}
}

func TestBroadcastLocalOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		persister CanonicalPersister
		accepted  bool
		message   string
	}{
		{"unavailable", nil, false, "error: local storage unconfirmed"},
		{"stored", broadcastPersister{outcome: CanonicalPublicationStored}, true, ""},
		{"duplicate", broadcastPersister{outcome: CanonicalPublicationDuplicate}, true, "duplicate: already stored locally"},
		{"compact", broadcastPersister{outcome: CanonicalPublicationRestricted}, true, "stored with restricted visibility"},
		{"blocked", broadcastPersister{outcome: CanonicalPublicationBlocked}, false, "blocked: local reply policy"},
		{"outside policy", broadcastPersister{outcome: CanonicalPublicationOutsidePolicy}, false, "blocked: local deployment policy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply := broadcastLocalResult(t, WSGateway{opts: WSGatewayOptions{Persister: tc.persister}})
			if reply[2] != tc.accepted || reply[3] != tc.message {
				t.Fatalf("unexpected local acknowledgement: %v", reply)
			}
		})
	}
}

func TestBroadcastRemoteSuccessSurvivesLocalFailure(t *testing.T) {
	upgrader := websocket.Upgrader{}
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		var frame []json.RawMessage
		if err := conn.ReadJSON(&frame); err != nil {
			t.Error(err)
			return
		}
		if len(frame) != 2 || string(frame[0]) != `"EVENT"` {
			t.Errorf("unexpected publication frame: %v", frame)
			return
		}
		if err := conn.WriteJSON([]any{"OK", eventIDFromRaw(frame[1]), true, "accepted by relay"}); err != nil {
			t.Error(err)
		}
	}))
	defer relay.Close()
	relayURL := "ws" + strings.TrimPrefix(relay.URL, "http")
	for _, fixture := range []broadcastPersister{
		{err: errors.New("fixture commit failed")}, {outcome: CanonicalPublicationOutsidePolicy},
	} {
		publisher := relaypublish.New()
		publisher.Dialer = websocket.DefaultDialer
		g := WSGateway{opts: WSGatewayOptions{Persister: fixture, Publisher: publisher}}
		event := buildSignedAuthEvent(t)
		frames, err := g.primalV1Broadcast(t.Context(), map[string]any{"event": event, "relays": []any{relayURL}})
		if err != nil {
			t.Fatal(err)
		}
		responses := decodeBroadcastResponses(t, frames, event["id"])
		if len(responses) != 2 || responses[0][0] != localBroadcastRelay || responses[0][1].([]any)[2] != false ||
			responses[1][0] != relayURL || responses[1][1].([]any)[2] != true {
			t.Fatalf("unexpected local or remote acknowledgement: %v", responses)
		}
	}
}

func TestBroadcastReplyChecksLocalStorageForSelectedInput(t *testing.T) {
	event := buildSignedAuthEvent(t)
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	for _, local := range []bool{false, true} {
		g, err := NewWSGateway(fakeEventReader{getEventRawByIDFn: func(_ context.Context, id string) (json.RawMessage, error) {
			if local && id == event["id"] {
				return raw, nil
			}
			return nil, store.ErrNotFound
		}}, WSGatewayOptions{})
		if err != nil {
			t.Fatal(err)
		}
		frames, err := g.primalV1BroadcastReply(t.Context(), map[string]any{"event": event})
		if err != nil {
			t.Fatal(err)
		}
		responses := decodeBroadcastResponses(t, frames, event["id"])
		if len(responses) != 1 || responses[0][1].([]any)[2] != local {
			t.Fatalf("local input=%t, responses=%v", local, responses)
		}
	}
}

func broadcastLocalResult(t *testing.T, g WSGateway) []any {
	t.Helper()
	event := buildSignedAuthEvent(t)
	frames, err := g.primalV1Broadcast(t.Context(), map[string]any{"event": event})
	if err != nil {
		t.Fatal(err)
	}
	responses := decodeBroadcastResponses(t, frames, event["id"])
	if len(responses) != 1 || responses[0][0] != localBroadcastRelay {
		t.Fatalf("unexpected local publication result: %+v", responses)
	}
	reply := responses[0][1].([]any)
	if len(reply) != 4 || reply[0] != "OK" || reply[1] != event["id"] {
		t.Fatalf("unexpected local acknowledgement: %v", reply)
	}
	return reply
}

func decodeBroadcastResponses(t *testing.T, frames []any, id any) [][]any {
	t.Helper()
	frame := frames[0].(map[string]any)
	if frame["kind"] != primalKindBroadcastResult {
		t.Fatalf("unexpected result frame: %v", frame)
	}
	var result []struct {
		EventID   string  `json:"event_id"`
		Responses [][]any `json:"responses"`
	}
	if err := json.Unmarshal([]byte(frame["content"].(string)), &result); err != nil {
		t.Fatal(err)
	}
	if len(result) != 1 || result[0].EventID != id {
		t.Fatalf("unexpected publication result: %+v", result)
	}
	return result[0].Responses
}
