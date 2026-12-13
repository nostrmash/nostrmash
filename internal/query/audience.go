package query

import (
	"context"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const observedAudienceReadTimeout = 400 * time.Millisecond

type observedAudienceCapability interface {
	GetObservedAudience(context.Context, string) (readmodel.AudienceCount, error)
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
	if count, err := reader.GetObservedAudience(ctx, key); err == nil {
		out.Observed = count
	}
	return out
}
