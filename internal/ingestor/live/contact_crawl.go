package live

import (
	"fmt"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
)

// ValidateContactCrawlImport keeps first imports within the same verification
// and scope as live kind-3 acceptance without staging invalid events, live
// checkpoints, observations, or duplicate provenance writes from the pilot.
func (p *Processor) ValidateContactCrawlImport(payload []byte, seenAt time.Time) (nostr.ValidationResult, error) {
	result := nostr.ValidateContactList(payload, p.validateOpts)
	if !result.Valid() || result.Event.Kind != 3 {
		return result, fmt.Errorf("crawl import requires a valid kind-3 event")
	}
	event := result.Event
	attrs := nostr.ParseEventAttributes(event.ID, event.Tags)
	if attrs.Expired(seenAt.Unix()) || (p.dropBridged && attrs.Bridged()) ||
		(p.blockedAuthors != nil && p.blockedAuthors.Blocked(event.Pubkey)) {
		return result, fmt.Errorf("crawl import is outside live ingest scope")
	}
	// The existing live trust gate admits valid kind 3 in every mode.
	return result, nil
}
