package readmodel

import "time"

// MaxFollowEvidencePairs bounds a single directed relationship verification.
const MaxFollowEvidencePairs = 50

// MaxFollowRosterSnapshot bounds decision-time reads of a single local roster.
const MaxFollowRosterSnapshot = 1000

// FollowPair identifies a directed relationship from the author of the
// contact list to the account that may appear in it.
type FollowPair struct {
	FollowerPubkey string `json:"follower_pubkey"`
	FollowedPubkey string `json:"followed_pubkey"`
}

type FollowEvidence struct {
	FollowPair
	Status         string     `json:"status"`
	Reason         string     `json:"reason,omitempty"`
	SourceEventID  *string    `json:"source_event_id,omitempty"`
	PublishedAt    *int64     `json:"published_at,omitempty"`
	FirstIndexedAt *time.Time `json:"first_indexed_at,omitempty"`
}

// MutualFollowSnapshot lists verified same-account mutuals from one snapshot.
// An incomplete result can contain verified pairs and must not be used as the
// complete roster.
type MutualFollowSnapshot struct {
	Pubkeys          []string
	IncompleteReason string
}
