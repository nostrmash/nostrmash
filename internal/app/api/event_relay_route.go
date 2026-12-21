package appapi

import (
	"context"
	"slices"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

type lookupRelayHealth interface {
	FreshLookupRelaySet(context.Context, []string, time.Time) (map[string]struct{}, error)
}

// Only shortlisted relays from the client's configured or admitted pool can
// receive a lookup. An author tag or share-link URL cannot add a destination.
func preferredEventRelay(
	registry lookupRelayHealth,
	authorRelays func(context.Context, string) ([]string, error),
	disabled []string,
) func(context.Context, readmodel.EventLookupHint, []string) string {
	disabled = canonicalPublicHints(disabled)
	return func(ctx context.Context, hint readmodel.EventLookupHint, pool []string) string {
		ctx, cancel := context.WithTimeout(ctx, 75*time.Millisecond)
		defer cancel()
		pick := func(raw []string) string {
			candidates := canonicalPublicHints(raw)
			candidates = slices.DeleteFunc(candidates, func(url string) bool {
				return !slices.Contains(pool, url) || slices.Contains(disabled, url)
			})
			if len(candidates) == 0 {
				return ""
			}
			ok, err := registry.FreshLookupRelaySet(ctx, candidates, time.Now().Add(-30*time.Minute))
			if err != nil {
				return ""
			}
			for _, url := range candidates {
				if _, healthy := ok[url]; healthy {
					return url
				}
			}
			return ""
		}
		if hinted := pick(hint.Relays); hinted != "" || hint.Author == "" {
			return hinted
		}
		relays, err := authorRelays(ctx, hint.Author)
		if err != nil {
			return ""
		}
		return pick(relays)
	}
}

func canonicalPublicHints(relays []string) []string {
	out := make([]string, 0, len(relays))
	for _, raw := range relays {
		url, err := relayurl.Normalize(raw, relayurl.NormalizeOptions{RequireTLS: true})
		if err == nil && relayurl.Validate(url, relayurl.ValidateOptions{}) == nil && !slices.Contains(out, url) {
			out = append(out, url)
		}
	}
	return out
}

type authorRelayRecords interface {
	LatestKind10002Raw(context.Context, string) ([]byte, error)
	LatestKind3Raw(context.Context, string) ([]byte, error)
}

func storedAuthorWriteRelays(ctx context.Context, store authorRelayRecords, pubkey string) ([]string, error) {
	kind10002, err := store.LatestKind10002Raw(ctx, pubkey)
	if err != nil {
		return nil, err
	}
	kind3, err := store.LatestKind3Raw(ctx, pubkey)
	if err != nil {
		return nil, err
	}
	return nostr.NormalizedAuthorWriteRelays(kind10002, kind3, true), nil
}
