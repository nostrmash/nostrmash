package api_primal

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestPrimalV1FollowersReturnsKind0Profiles(t *testing.T) {
	followed := strings.Repeat("ab", 32)
	smaller := strings.Repeat("11", 32)
	larger := strings.Repeat("22", 32)
	gateway := mustNewWSGateway(t, fakeEventReader{
		listFollowersByAudienceFn: func(context.Context, string, int) ([]readmodel.ProfileFollowerCount, error) {
			return []readmodel.ProfileFollowerCount{
				{Pubkey: smaller, FollowerCount: 45},
				{Pubkey: larger, FollowerCount: 13467},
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
	if kind != 0 || pubkey != larger {
		t.Fatalf("first event = kind %d pubkey %s, want kind 0 for %s", kind, pubkey, larger)
	}
	kind, pubkey = eventKindAndPubkey(t, events[1])
	if kind != 0 || pubkey != smaller {
		t.Fatalf("second event = kind %d pubkey %s, want kind 0 for %s", kind, pubkey, smaller)
	}
	if kind, _ := eventKindAndPubkey(t, events[2]); kind != primalKindUserScore {
		t.Fatalf("third event kind = %d, want %d", kind, primalKindUserScore)
	}
	kind, _ = eventKindAndPubkey(t, events[3])
	if kind != primalKindUserFollowers {
		t.Fatalf("fourth event kind = %d, want %d", kind, primalKindUserFollowers)
	}
	content, _ := events[3].(map[string]any)["content"].(string)
	if !strings.Contains(content, smaller) || !strings.Contains(content, "13467") {
		t.Fatalf("follower count map = %s, want the larger audience", content)
	}
}

func TestPrimalV1ProfileFollowedByRanksTheViewersFollows(t *testing.T) {
	viewed := strings.Repeat("ab", 32)
	viewer := strings.Repeat("cd", 32)
	smaller := strings.Repeat("11", 32)
	larger := strings.Repeat("22", 32)
	gateway := mustNewWSGateway(t, fakeEventReader{
		listProfileFollowedByFn: func(context.Context, string, string, int) ([]readmodel.ProfileFollowerCount, error) {
			return []readmodel.ProfileFollowerCount{
				{Pubkey: smaller, FollowerCount: 12},
				{Pubkey: larger, FollowerCount: 9000},
			}, nil
		},
	}, WSGatewayOptions{Dialect: WSDialectPrimalV1})

	events, err := gateway.primalV1ProfileFollowedBy(context.Background(), map[string]any{
		"pubkey":      viewed,
		"user_pubkey": viewer,
		"limit":       6,
	})
	if err != nil {
		t.Fatalf("primalV1ProfileFollowedBy: %v", err)
	}
	kind, pubkey := eventKindAndPubkey(t, events[0])
	if kind != 0 || pubkey != larger {
		t.Fatalf("first event = kind %d pubkey %s, want kind 0 for %s", kind, pubkey, larger)
	}
	content, _ := events[len(events)-1].(map[string]any)["content"].(string)
	if !strings.Contains(content, "9000") {
		t.Fatalf("follower count map = %s, want the larger audience", content)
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
