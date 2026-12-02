package relayintel

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
)

// SourceEvent is a caller-supplied signed configuration event.
// It is used to build a proposal and is not stored.
type SourceEvent struct {
	Raw       json.RawMessage
	ID        string
	Pubkey    string
	Kind      int
	CreatedAt int64
	DTag      string
}

// ValidateSourceEvents checks signature, author, kind, and coordinate.
// Two events for the same coordinate are rejected. The events are not persisted.
func ValidateSourceEvents(author string, raws []json.RawMessage) (map[string]SourceEvent, error) {
	out := map[string]SourceEvent{}
	if len(raws) > 8 {
		return nil, invalidf("at most 8 source events can be supplied")
	}
	author = strings.ToLower(strings.TrimSpace(author))
	for _, raw := range raws {
		if len(raw) == 0 || string(raw) == "null" {
			continue
		}
		if len(raw) > 64*1024 {
			return nil, invalidf("a source event is larger than 64KB")
		}
		ev, err := validateSignedEvidence(author, raw)
		if err != nil {
			return nil, err
		}
		if !HandlesKind(ev.Kind) {
			return nil, invalidf("source event kind %d is not a supported configuration list", ev.Kind)
		}
		dTag := ""
		if ev.Kind == KindRelaySet {
			dTag = firstD(ev.Tags)
		}
		key := sourceKey(ev.Kind, dTag)
		if _, exists := out[key]; exists {
			return nil, invalidf("two source events were supplied for the same list")
		}
		out[key] = SourceEvent{
			Raw: append(json.RawMessage(nil), raw...), ID: ev.ID, Pubkey: strings.ToLower(ev.Pubkey),
			Kind: ev.Kind, CreatedAt: ev.CreatedAt, DTag: dTag,
		}
	}
	return out, nil
}

func sourceKey(kind int, dTag string) string {
	return fmt.Sprintf("%d\x00%s", kind, dTag)
}

func validateSignedEvidence(author string, raw json.RawMessage) (*nostr.Event, error) {
	parsed := nostr.ParseAndValidate(raw, nostr.Options{MaxRawJSONBytes: 64 * 1024, MaxContentBytes: 32 * 1024})
	if !parsed.Valid() || parsed.Event == nil {
		return nil, invalidf("source event signature is invalid")
	}
	ev := parsed.Event
	if !strings.EqualFold(ev.Pubkey, author) {
		return nil, invalidf("source event pubkey does not match the requested account")
	}
	if ev.CreatedAt <= 0 || ev.CreatedAt > time.Now().Add(2*time.Hour).Unix() {
		return nil, invalidf("source event created_at is not usable")
	}
	return ev, nil
}

// validateDeletionEvents accepts only signed requests by the account owner.
// An e tag identifies a version. Only an applicable a tag identifies a
// coordinate without having to obtain the event it references.
func validateDeletionEvents(author string, raws []json.RawMessage) (deletionView, error) {
	view := deletionView{ByEvent: map[string]bool{}, EventTimes: map[string]int64{}, ByCoord: map[string]int64{}}
	if len(raws) > 8 {
		return view, invalidf("at most 8 deletion events can be supplied")
	}
	for _, raw := range raws {
		ev, err := validateSignedEvidence(author, raw)
		if err != nil {
			return view, err
		}
		if ev.Kind != 5 {
			return view, invalidf("deletion_events accepts only kind 5")
		}
		for _, tag := range ev.Tags {
			if len(tag) < 2 {
				continue
			}
			target := strings.ToLower(strings.TrimSpace(tag[1]))
			switch tag[0] {
			case "e":
				if validPubkey(target) {
					view.ByEvent[target] = true
					view.EventTimes[target] = max(view.EventTimes[target], ev.CreatedAt)
				}
			case "a":
				addr, ok := nostr.ParseAddressCoordinate(tag[1])
				if ok && addr.Pubkey == author && HandlesKind(addr.Kind) {
					dTag := addr.DTag
					if !AddressableKind(addr.Kind) {
						dTag = ""
					}
					key := sourceKey(addr.Kind, dTag)
					view.ByCoord[key] = max(view.ByCoord[key], ev.CreatedAt)
				}
			}
		}
	}
	return view, nil
}
