package query

import (
	"context"
	"fmt"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type recommendationsCapability interface {
	GetGlobalRecommendations(context.Context, int) (readmodel.Recommendations, error)
}

// GetGlobalRecommendations is shared by native discovery and Open Ranking.
// It uses a bounded published score prefix, profiles and current moderation.
func (s Service) GetGlobalRecommendations(ctx context.Context, limit int) (readmodel.Recommendations, error) {
	if limit < 1 || limit > 100 {
		return readmodel.Recommendations{}, fmt.Errorf("recommendations limit must be between 1 and 100")
	}
	reader := s.capabilities.social.recommendations
	if reader == nil {
		return readmodel.Recommendations{}, unsupportedCapabilityError("global recommendations")
	}
	ctx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancel()
	return reader.GetGlobalRecommendations(ctx, limit)
}
