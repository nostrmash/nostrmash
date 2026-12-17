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

// MaxFollowWitnesses bounds one authenticated decision snapshot.
const MaxFollowWitnesses = 8000

// FollowWitness records a previously verified verdict bound to a source event.
// It is meaningful only when recorded by a trusted server.
type FollowWitness struct {
	FollowPair
	SourceEventID string `json:"source_event_id"`
	Status        string `json:"status"`
}

type FollowWitnessMismatch struct {
	Index  int    `json:"index"`
	Reason string `json:"reason"`
}

// MaxMutualRosterCandidates bounds outgoing candidates before reciprocal checks.
const MaxMutualRosterCandidates = 2000

type MutualCandidateRequest struct {
	OwnerPubkey  string `json:"owner_pubkey"`
	OwnerEventID string `json:"owner_event_id,omitempty"`
	After        string `json:"after,omitempty"`
}

type MutualCandidatePage struct {
	OwnerEventID     string           `json:"owner_event_id,omitempty"`
	Candidates       []FollowEvidence `json:"candidates"`
	NextAfter        string           `json:"next_after,omitempty"`
	Exhausted        bool             `json:"exhausted"`
	IncompleteReason string           `json:"incomplete_reason,omitempty"`
}

type FollowWitnessValidation struct {
	IncompleteReason string                  `json:"incomplete_reason,omitempty"`
	Checked          int                     `json:"checked"`
	AsOf             time.Time               `json:"as_of"`
	Mismatches       []FollowWitnessMismatch `json:"mismatches"`
}
