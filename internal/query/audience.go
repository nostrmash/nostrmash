package query

import (
	"context"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const observedAudienceReadTimeout = 400 * time.Millisecond

type observedAudienceCapability interface {
	GetLocalAudience(context.Context, string, bool) (readmodel.Audience, error)
}

// GetAudience keeps the two measures independent. The legacy trusted
// follower field is not a publication of this versioned qualification.
func (s Service) GetAudience(ctx context.Context, key string, includeQualified bool) readmodel.Audience {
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
	if includeQualified {
		qualifiedCtx, qualifiedCancel := context.WithTimeout(ctx, observedAudienceReadTimeout/2)
		audience, err := reader.GetLocalAudience(qualifiedCtx, key, true)
		qualifiedCancel()
		if err == nil {
			return audience
		}
		out.Qualified.Status = readmodel.AudienceUnavailable
		out.Qualified.Reason = "publication_read_unavailable"
	}
	if audience, err := reader.GetLocalAudience(ctx, key, false); err == nil {
		out.Observed = audience.Observed
		out.Follows = audience.Follows
	}
	return out
}
