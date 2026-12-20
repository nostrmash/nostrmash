package readmodel

import "time"

type Recommendation struct {
	Pubkey string  `json:"pubkey"`
	Rank   float64 `json:"rank"`
}

type Recommendations struct {
	Items       []Recommendation `json:"results"`
	RunID       int64            `json:"generation"`
	PublishedAt *time.Time       `json:"published_at,omitempty"`
	Building    bool             `json:"-"`
}
