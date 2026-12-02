package relayintel

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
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

const (
	maxSourceEvents   = 32
	maxSourceVersions = 4
	maxDeletionEvents = 8
)

// ErrEvidenceLimit identifies a bounded request that must be narrowed or retried.
var ErrEvidenceLimit = errors.New("source evidence exceeds the request budget")

func evidenceLimit(field string, limit int) error {
	return fmt.Errorf("%w: %s accepts at most %d events; narrow the selected scope without dropping applicable evidence", ErrEvidenceLimit, field, limit)
}

// ValidateSourceEvents checks signature, author, kind, and coordinate before
// any versions are compared or suppressed. Supplying the same ID twice does
// not consume the per-coordinate budget. No evidence is persisted.
func ValidateSourceEvents(author string, raws []json.RawMessage) (map[string][]SourceEvent, error) {
	out := map[string][]SourceEvent{}
	if len(raws) > maxSourceEvents {
		return nil, evidenceLimit("source_events", maxSourceEvents)
	}
	seen := map[string]bool{}
	author = strings.ToLower(strings.TrimSpace(author))
	for _, raw := range raws {
		if len(raw) == 0 || string(raw) == "null" {
			continue
		}
		ev, err := validateSignedEvidence(author, raw)
		if err != nil {
			return nil, err
		}
		if !HandlesKind(ev.Kind) {
			return nil, invalidf("source event kind %d is not a supported configuration list", ev.Kind)
		}
		if seen[ev.ID] {
			continue
		}
		seen[ev.ID] = true
		dTag := ""
		if AddressableKind(ev.Kind) {
			dTag = firstD(ev.Tags)
			if len(dTag) > 1024 {
				return nil, invalidf("source event coordinate is too long")
			}
		}
		key := sourceKey(ev.Kind, dTag)
		if len(out[key]) >= maxSourceVersions {
			return nil, evidenceLimit("source_events per coordinate", maxSourceVersions)
		}
		out[key] = append(out[key], SourceEvent{
			Raw: append(json.RawMessage(nil), raw...), ID: ev.ID, Pubkey: strings.ToLower(ev.Pubkey),
			Kind: ev.Kind, CreatedAt: ev.CreatedAt, DTag: dTag,
		})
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
	if len(raws) > maxDeletionEvents {
		return view, evidenceLimit("deletion_events", maxDeletionEvents)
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
				kind, owner, dTag, ok := ParseDeletionCoordinate(tag[1])
				if ok && owner == author && HandlesKind(kind) {
					key := sourceKey(kind, dTag)
					view.ByCoord[key] = max(view.ByCoord[key], ev.CreatedAt)
				}
			}
		}
	}
	return view, nil
}

// ParseDeletionCoordinate reads the address used by relay projection and
// request-local deletion evidence. Ordinary replaceable kinds ignore d tags.
func ParseDeletionCoordinate(value string) (kind int, pubkey, dTag string, ok bool) {
	value = strings.TrimLeft(value, " \t")
	kindEnd := strings.IndexByte(value, ':')
	if kindEnd <= 0 || kindEnd >= len(value)-1 {
		return 0, "", "", false
	}
	kind, err := strconv.Atoi(value[:kindEnd])
	if err != nil {
		return 0, "", "", false
	}
	rest := value[kindEnd+1:]
	pubEnd := strings.IndexByte(rest, ':')
	if pubEnd == -1 {
		if len(rest) != 64 {
			return 0, "", "", false
		}
		return kind, strings.ToLower(rest), "", true
	}
	if pubEnd != 64 {
		return 0, "", "", false
	}
	pubkey = strings.ToLower(rest[:pubEnd])
	dTag = rest[pubEnd+1:]
	if len(dTag) > 1024 {
		return 0, "", "", false
	}
	if !AddressableKind(kind) {
		dTag = ""
	}
	return kind, pubkey, dTag, true
}
