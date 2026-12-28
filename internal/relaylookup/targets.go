package relaylookup

import (
	"encoding/json"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// Only requested, validated events reach the collector. Keep one winner per
// requested ID or author and one attributable receipt per relay for that winner.
type lookupTargets struct {
	profiles   bool
	freshSince int64
	wanted     map[string]struct{}
	winners    map[string]targetMatch
	matched    map[string]struct{}
}

type targetMatch struct {
	event    *nostr.Event
	raw      json.RawMessage
	receipts []readmodel.RelayEventObservation
}

func newLookupTargets(keys []string, profiles bool) *lookupTargets {
	t := &lookupTargets{
		profiles: profiles,
		wanted:   make(map[string]struct{}, len(keys)),
		winners:  make(map[string]targetMatch, len(keys)),
		matched:  make(map[string]struct{}, len(keys)),
	}
	for _, key := range keys {
		t.wanted[key] = struct{}{}
	}
	return t
}

func (t *lookupTargets) key(event *nostr.Event) string {
	if t.profiles {
		return event.Pubkey
	}
	return event.ID
}

// match is called by the relay readers. Only the collector changes winners.
func (t *lookupTargets) match(obs readmodel.RelayEventObservation) (targetMatch, string) {
	event, raw, err := validateFetchedEvent(obs.RawJSON)
	if err != nil {
		return targetMatch{}, "invalid_event"
	}
	if _, ok := t.wanted[t.key(event)]; !ok || (t.profiles && event.Kind != 0) {
		return targetMatch{}, "out_of_filter"
	}
	match := targetMatch{event: event, raw: raw}
	if obs.RelayURL == "" {
		return match, "unattributed_event"
	}
	match.receipts = []readmodel.RelayEventObservation{obs}
	return match, ""
}

func (t *lookupTargets) add(next targetMatch) bool {
	key := t.key(next.event)
	// An old profile is still usable. Give other relays the full request
	// budget to improve it before starting the short comparison window.
	if len(next.receipts) > 0 && (!t.profiles || next.event.CreatedAt >= t.freshSince) {
		t.matched[key] = struct{}{}
	}
	current, ok := t.winners[key]
	switch {
	case !ok || newerMetadata(next.event.CreatedAt, next.event.ID, current.event.CreatedAt, current.event.ID):
		t.winners[key] = next
	case current.event.ID == next.event.ID && len(next.receipts) > 0:
		receipt := next.receipts[0]
		for _, seen := range current.receipts {
			if seen.RelayURL == receipt.RelayURL {
				return t.satisfied()
			}
		}
		if len(current.receipts) == 0 {
			current.raw = next.raw
		}
		current.receipts = append(current.receipts, receipt)
		t.winners[key] = current
	}
	return t.satisfied()
}

func (t *lookupTargets) satisfied() bool {
	return len(t.matched) == len(t.wanted)
}

func newerMetadata(nextTime int64, nextID string, currentTime int64, currentID string) bool {
	return nextTime > currentTime || (nextTime == currentTime && nextID < currentID)
}

func (t *lookupTargets) observedProfiles() map[string]readmodel.ObservedProfile {
	out := make(map[string]readmodel.ObservedProfile, len(t.winners))
	for key, match := range t.winners {
		profileJSON := json.RawMessage(`{}`)
		var metadata map[string]any
		if err := json.Unmarshal([]byte(match.event.Content), &metadata); err == nil {
			if encoded, err := json.Marshal(metadata); err == nil {
				profileJSON = encoded
			}
		}
		out[key] = readmodel.ObservedProfile{
			Profile: readmodel.Profile{
				Pubkey: key, MetadataEventID: match.event.ID,
				MetadataCreatedAt: match.event.CreatedAt, ProfileJSON: profileJSON,
			},
			// Only the winning signed tags matter here. Omit the ID to avoid decoding proof of work.
			Bridged:           len(match.receipts) > 0 && len(match.event.Tags) > 0 && nostr.ParseEventAttributes("", match.event.Tags).Bridged(),
			RelayObservations: match.receipts,
		}
	}
	return out
}
