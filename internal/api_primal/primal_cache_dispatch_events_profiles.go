package api_primal

import (
	"context"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func (g WSGateway) cacheDispatchEvents(ctx context.Context, kwargs map[string]any) ([]any, error) {
	ids := toStringSlice(kwargs["event_ids"])
	found, err := g.query.GetEventBatch(readmodel.WithLookupOrigin(ctx, readmodel.LookupOriginPrimal), ids)
	if err != nil {
		return nil, &primalLookupNotice{message: "event fetch failed", cause: err}
	}
	out := make([]any, 0, len(found))
	for _, id := range ids {
		if raw, ok := found[id]; ok {
			out = append(out, raw)
		}
	}
	return out, nil
}

func (g WSGateway) cacheDispatchUserProfile(ctx context.Context, kwargs map[string]any) ([]any, error) {
	pubkey, _ := kwargs["pubkey"].(string)
	profile, err := g.query.GetProfile(readmodel.WithLookupOrigin(ctx, readmodel.LookupOriginPrimal), pubkey)
	if err != nil {
		return nil, &primalLookupNotice{message: "profile fetch failed", cause: err}
	}
	return []any{map[string]any{
		"pubkey":              profile.Pubkey,
		"metadata_event_id":   profile.MetadataEventID,
		"metadata_created_at": profile.MetadataCreatedAt,
		"profile":             profile.ProfileJSON,
	}}, nil
}

func (g WSGateway) cacheDispatchUserInfos(ctx context.Context, kwargs map[string]any) ([]any, error) {
	pubkeys := toStringSlice(kwargs["pubkeys"])
	result, err := g.query.GetUserInfos(readmodel.WithLookupOrigin(ctx, readmodel.LookupOriginPrimal), pubkeys)
	if err != nil {
		return nil, &primalLookupNotice{message: "profile batch fetch failed", cause: err}
	}
	out := make([]any, 0, len(result.Profiles))
	for _, profile := range result.Profiles {
		out = append(out, map[string]any{
			"pubkey":              profile.Pubkey,
			"metadata_event_id":   profile.MetadataEventID,
			"metadata_created_at": profile.MetadataCreatedAt,
			"profile":             profile.ProfileJSON,
		})
	}
	return out, nil
}
