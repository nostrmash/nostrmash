package readmodel

import "time"

const AudienceVersion = "local-audience-v1"

type AudienceStatus string

const (
	AudienceReady       AudienceStatus = "ready"
	AudiencePending     AudienceStatus = "pending"
	AudienceStale       AudienceStatus = "stale"
	AudienceUnknown     AudienceStatus = "unknown"
	AudienceUnavailable AudienceStatus = "unavailable"
)

// AudienceCount carries a count only when its input and policy are usable.
type AudienceCount struct {
	Status     AudienceStatus `json:"status"`
	Count      *int64         `json:"count,omitempty"`
	ObservedAt *time.Time     `json:"observed_at,omitempty"`
	ComputedAt *time.Time     `json:"computed_at,omitempty"`
	ExpiresAt  *time.Time     `json:"expires_at,omitempty"`
	Policy     string         `json:"policy,omitempty"`
	Generation *int64         `json:"generation,omitempty"`
	Reason     string         `json:"reason,omitempty"`
}

type Audience struct {
	Version   string        `json:"version"`
	Observed  AudienceCount `json:"observed"`
	Follows   *int64        `json:"follows,omitempty"`
	Qualified AudienceCount `json:"qualified"`
}
