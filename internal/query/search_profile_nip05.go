package query

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/nip05"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// An exact verified address is a single local identity. Ordinary search
// remains the fallback if there is no current proof for that address.
func (s Service) searchVerifiedNIP05Profile(ctx context.Context, params ProfileSearchParams) ([]Profile, bool, error) {
	if !s.searchVerifiedNIP05Enabled || params.Sort != "relevant" {
		return nil, false, nil
	}
	normalized := normalizeProfileSearchQuery(params.Query)
	address := normalized.NormalizedQuery
	if len(address) > 320 || strings.ContainsAny(address, " \t\r\n") || normalized.CanonicalIdentifier != "" {
		return nil, false, nil
	}
	local, domain, ok := nip05.SplitIdentifier(address)
	if !ok {
		return nil, false, nil
	}
	reader, ok := s.reader.(interface {
		FindVerifiedNIP05Profile(context.Context, string) (Profile, error)
	})
	if !ok {
		return nil, false, unsupportedCapabilityError("verified NIP-05 lookup")
	}
	evidenceCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	profile, err := reader.FindVerifiedNIP05Profile(evidenceCtx, local+"@"+domain)
	if IsNotFound(err) {
		return nil, false, nil
	}
	if err != nil {
		readmodel.SearchDiagnosticsFrom(ctx).SetSectionError("profiles", err)
		return nil, false, fmt.Errorf("resolve verified NIP-05 address: %w", err)
	}
	diag := readmodel.SearchDiagnosticsFrom(ctx)
	diag.ObserveTotal("profiles", 1, false)
	if params.Offset > 0 {
		return []Profile{}, true, nil
	}
	profiles := []Profile{profile}
	s.attachProfileSignals(ctx, profiles)
	if signal, ok := diag.ProfileSignal(profile.Pubkey); ok {
		// The signal query runs after the exact proof snapshot. Keep the
		// verified claim in the response if metadata changed in between.
		signal.NIP05 = profileScoreInput(profile).NIP05
		diag.PutProfileSignal(signal)
	}
	return profiles, true, nil
}
