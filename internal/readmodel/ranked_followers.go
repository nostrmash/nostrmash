package readmodel

import (
	"errors"
	"time"
)

// ErrRankedFollowersBudget means an exact top page could not be established
// within the allowed read work. Callers must not treat it as an empty audience.
var ErrRankedFollowersBudget = errors.New("ranked followers work budget exhausted")

type RankedFollower struct {
	Pubkey string
	Score  float64
	Ranked bool
}

type RankedFollowers struct {
	Known       bool
	Items       []RankedFollower
	Total       *int64
	PublishedAt *time.Time
	Building    bool
	RunID       int64
}
