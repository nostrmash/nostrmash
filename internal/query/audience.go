package query

import (
	"context"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const observedAudienceReadTimeout = 400 * time.Millisecond

type observedAudienceCapability interface {
	GetLocalAudience(context.Context, string) (readmodel.AudienceCount, *int64, error)
}

// GetAudience keeps the two measures independent. The legacy trusted
// follower field is not a publication of this versioned qualification.
func (s Service) GetAudience(ctx context.Context, key string) readmodel.Audience {
	out := readmodel.Audience{
		Version: readmodel.AudienceVersion,
		Observed: readmodel.AudienceCount{
			Status: readmodel.AudienceUnavailable, Reason: "read_unavailable",
		},
		Qualified: readmodel.AudienceCount{
			Status: readmodel.AudienceUnknown, Reason: "no_qualification_publication",
		},
	}
	reader := s.capabilities.social.observedAudience
	if reader == nil {
		return out
	}
	ctx, cancel := context.WithTimeout(ctx, observedAudienceReadTimeout)
	defer cancel()
	if count, follows, err := reader.GetLocalAudience(ctx, key); err == nil {
		out.Observed = count
		out.Follows = follows
	}
	return out
}
