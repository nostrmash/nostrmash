package query

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const rankedFollowersReadTimeout = 400 * time.Millisecond

type rankedFollowersCapability interface {
	GetRankedFollowers(ctx context.Context, pubkey string, limit int, minPublication time.Time) (readmodel.RankedFollowers, error)
}

// GetRankedFollowers returns the exact bounded top page of observed local
// followers. Callers interpret the publication freshness and optional
// total. Unranked local followers carry a score of zero and Ranked false.
func (s Service) GetRankedFollowers(ctx context.Context, pubkey string, limit int, maxScoreAge time.Duration) (readmodel.RankedFollowers, error) {
	pubkey = strings.ToLower(strings.TrimSpace(pubkey))
	var decoded [32]byte
	if len(pubkey) != 64 {
		return readmodel.RankedFollowers{}, fmt.Errorf("ranked follower target must be a public key")
	}
	if _, err := hex.Decode(decoded[:], []byte(pubkey)); err != nil {
		return readmodel.RankedFollowers{}, fmt.Errorf("ranked follower target must be a public key")
	}
	if maxScoreAge <= 0 {
		return readmodel.RankedFollowers{}, fmt.Errorf("ranked follower publication age budget must be positive")
	}
	reader := s.capabilities.social.rankedFollowers
	if reader == nil {
		return readmodel.RankedFollowers{}, unsupportedCapabilityError("ranked followers")
	}
	ctx, cancel := context.WithTimeout(ctx, rankedFollowersReadTimeout)
	defer cancel()
	return reader.GetRankedFollowers(ctx, pubkey, normalizeAuthorEventsLimit(limit), time.Now().Add(-maxScoreAge))
}
