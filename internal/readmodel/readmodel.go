// Package readmodel holds transport- and storage-neutral read models shared
// across the query, meili, and store layers. Keeping these DTOs in a leaf
// package lets lower-level adapters (e.g. meili) return domain values without
// importing the higher-level query orchestration layer, and lets query map at
// the store edge without a hard dependency on the concrete store package.
package readmodel

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// ErrNotFound is the storage-neutral sentinel returned when a requested record
// does not exist. store re-exports this value so both layers share one sentinel.
var ErrNotFound = errors.New("not found")

// ErrEventWithheld means an observed event must not be exposed as a lookup hit.
var ErrEventWithheld = errors.New("event observation withheld")

// ErrLookupReadThrough means a verified receipt can be returned without a
// durable write. It must not be reported as a successful local persistence.
var ErrLookupReadThrough = errors.New("event observation is read-through only")

// ErrLookupOutsideRetention is read-through for a note below the serving frontier.
var ErrLookupOutsideRetention = fmt.Errorf("outside the note retention frontier: %w", ErrLookupReadThrough)

// ErrInvalidLookupReceipt identifies a receipt the writer will never admit.
var ErrInvalidLookupReceipt = errors.New("invalid or ineligible lookup receipt")

// ErrLookupReceiptExpired identifies an authentic observation that is too old for admission.
var ErrLookupReceiptExpired = errors.Join(ErrInvalidLookupReceipt, errors.New("lookup receipt expired"))

// Profile is a projected profile read model (metadata event plus provenance).
type Profile struct {
	Pubkey            string
	MetadataEventID   string
	MetadataCreatedAt int64
	ProfileJSON       json.RawMessage
}

// ObservedProfile carries signed provenance for a profile fetched from a relay.
type ObservedProfile struct {
	Profile
	// Bridged describes the signed winner for aggregate accounting only.
	// The guarded writer independently validates the original receipt.
	Bridged           bool                    `json:"-"`
	RelayObservations []RelayEventObservation `json:"-"`
}

// RelayEventObservation is the original signed payload and local receipt
// time from a specific relay subscription.
type RelayEventObservation struct {
	RawJSON    json.RawMessage
	RelayURL   string
	ObservedAt time.Time
}

// ObservedEvent carries the usable read response and its attributable receipts.
type ObservedEvent struct {
	RawJSON           json.RawMessage
	RelayObservations []RelayEventObservation
}

// HashtagSuggestion is a lightweight hashtag suggestion entry.
type HashtagSuggestion struct {
	Hashtag       string `json:"hashtag"`
	EventCount    int64  `json:"event_count"`
	UniqueAuthors int64  `json:"unique_authors"`
}

// SearchDocument is a neutral representation of a search index document.
type SearchDocument struct {
	EntityType     string
	EntityID       string
	Title          string
	Body           string
	Aliases        []string
	IdentityTokens []string
	Freshness      time.Time
	Popularity     float64
	TrustScore     *float64
	Score          float64
}
