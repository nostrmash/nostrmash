package api_primal

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestPrimalV1FollowersReturnsKind0Profiles(t *testing.T) {
	followed := strings.Repeat("ab", 32)
	smaller := strings.Repeat("11", 32)
	larger := strings.Repeat("22", 32)
	gateway := mustNewWSGateway(t, fakeEventReader{
		getFollowersFn: func(context.Context, string, int) ([]json.RawMessage, error) {
			return []json.RawMessage{
				json.RawMessage(`{"follower_pubkey":"` + larger + `","source_event_id":"edge-large","contact_list_created_at":10}`),
				json.RawMessage(`{"follower_pubkey":"` + smaller + `","source_event_id":"edge-small","contact_list_created_at":90}`),
				json.RawMessage(`{"id":"note1","pubkey":"` + followed + `","kind":1,"content":"not a follower"}`),
			}, nil
		},
	}, WSGatewayOptions{Dialect: WSDialectPrimalV1})

	events, err := gateway.primalV1Followers(context.Background(), map[string]any{
		"pubkey": followed,
		"limit":  20,
	})
	if err != nil {
		t.Fatalf("primalV1Followers: %v", err)
	}
	if len(events) != 4 {
		t.Fatalf("events = %d, want kind 0 for each follower plus the two count maps", len(events))
	}
	kind, pubkey := eventKindAndPubkey(t, events[0])
	if kind != 0 || pubkey != smaller {
		t.Fatalf("first event = kind %d pubkey %s, want kind 0 for %s", kind, pubkey, smaller)
	}
	kind, pubkey = eventKindAndPubkey(t, events[1])
	if kind != 0 || pubkey != larger {
		t.Fatalf("second event = kind %d pubkey %s, want kind 0 for %s", kind, pubkey, larger)
	}
	if kind, _ := eventKindAndPubkey(t, events[2]); kind != primalKindUserScore {
		t.Fatalf("third event kind = %d, want %d", kind, primalKindUserScore)
	}
	kind, _ = eventKindAndPubkey(t, events[3])
	if kind != primalKindUserFollowers {
		t.Fatalf("fourth event kind = %d, want %d", kind, primalKindUserFollowers)
	}
	content, _ := events[3].(map[string]any)["content"].(string)
	if !strings.Contains(content, smaller) || !strings.Contains(content, larger) {
		t.Fatalf("follower count map = %s, want both follower pubkeys", content)
	}
}

func TestPrimalV1FollowersRejectsABadPubkey(t *testing.T) {
	gateway := mustNewWSGateway(t, fakeEventReader{}, WSGatewayOptions{Dialect: WSDialectPrimalV1})
	if _, err := gateway.primalV1Followers(context.Background(), map[string]any{"pubkey": "alice"}); err == nil {
		t.Fatal("expected an invalid pubkey to fail")
	}
}

func eventKindAndPubkey(t *testing.T, event any) (int, string) {
	t.Helper()
	switch typed := event.(type) {
	case map[string]any:
		kind, _ := kindOf(typed["kind"])
		return kind, strings.ToLower(strings.TrimSpace(stringValue(typed["pubkey"])))
	case json.RawMessage:
		identity := identityFromRaw(typed)
		return identity.kind, identity.pubkey
	default:
		t.Fatalf("unexpected event type %T", event)
		return 0, ""
	}
}
