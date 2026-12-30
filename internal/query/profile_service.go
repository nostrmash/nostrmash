package query

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/traceutil"
)

type profileService struct {
	reader    ProfileReader
	fallback  FallbackReader
	persister FallbackProfilePersister
	policy    fallbackPolicyRuntime
}

// NewProfileService constructs a profile-only orchestration service from a narrow dependency.
func NewProfileService(reader ProfileReader) ProfileService {
	return profileService{reader: reader}
}

func (s Service) GetUserInfos(ctx context.Context, pubkeys []string) (UserInfosResult, error) {
	return profileService{reader: s.reader, fallback: s.fallback, persister: s.fallbackPersister, policy: s.fallbackPolicy()}.GetProfiles(ctx, pubkeys)
}

func (s Service) GetProfiles(ctx context.Context, pubkeys []string) (UserInfosResult, error) {
	return s.GetUserInfos(ctx, pubkeys)
}

func (s profileService) GetProfile(ctx context.Context, pubkey string) (Profile, error) {
	normalized := CanonicalizePubkey(pubkey)
	if normalized == "" {
		normalized = strings.TrimSpace(pubkey)
	}
	if normalized == "" {
		return Profile{}, fmt.Errorf("pubkey is required")
	}
	row, err := s.lookupLocalProfile(ctx, normalized)
	if readmodel.DirectLookupCaller(ctx, fallbackEntityProfile) != "" {
		if observer, ok := s.persister.(interface {
			ObserveLocalProfile(context.Context, string, readmodel.Profile, error)
		}); ok {
			observer.ObserveLocalProfile(ctx, normalized, row, err)
		}
	}
	if errors.Is(err, readmodel.ErrNotFound) {
		return s.fetchMissingProfile(ctx, normalized, err)
	}
	if err == nil {
		observeDirectLookup(ctx, fallbackEntityProfile, "local_hit")
	} else {
		observeDirectLookup(ctx, fallbackEntityProfile, "local_error")
	}
	return row, err
}

func (s profileService) lookupLocalProfile(ctx context.Context, key string) (Profile, error) {
	row, err := s.reader.GetProfileByPubkey(ctx, key)
	observeInitialLocal(ctx, readmodel.FallbackProfileByPubkey, err)
	if err == nil || errors.Is(err, readmodel.ErrNotFound) {
		metrics.ObserveLookupLocal("profile_by_pubkey", err == nil)
	}
	return row, err
}

func (s profileService) fetchMissingProfile(ctx context.Context, normalized string, miss error) (Profile, error) {
	if s.fallback == nil {
		observeDirectLookup(ctx, fallbackEntityProfile, "fallback_disabled")
		return Profile{}, miss
	}
	allowedPubkeys, allTrusted := s.policy.admitProfiles(ctx, []string{normalized}, fallbackLookupDirect)
	if len(allowedPubkeys) == 0 {
		observeDirectLookup(ctx, fallbackEntityProfile, "policy_miss")
		return Profile{}, miss
	}
	maxAttempts, maxTimeBudget := s.policy.executionBounds(!allTrusted)
	started := time.Now()
	ctx = readmodel.WithFallbackSurface(ctx, readmodel.FallbackProfileByPubkey)
	fallbackCtx, fallbackSpan := traceutil.StartSpan(ctx, "query.get_profile.fallback", traceutil.KV("fallback.surface", "profile_by_pubkey"))
	budgetCtx, cancel := withFallbackTimeBudget(fallbackCtx, maxTimeBudget)
	defer cancel()
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		observeFallbackAttemptByEntity(fallbackEntityProfile)
		foundByPubkey, fallbackErr := s.fallback.FetchProfilesByPubkeys(budgetCtx, allowedPubkeys)
		if errors.Is(fallbackErr, readmodel.ErrProfileLookupCompletedMiss) {
			if s.policy.mode == trustModeOpen && readmodel.WantsProfileMissEvidence(ctx) {
				fallbackSpan.End(nil)
				observeFallbackResultByEntity(fallbackEntityProfile, fallbackResultMiss, time.Since(started))
				observeDirectLookup(ctx, fallbackEntityProfile, "relay_miss")
				return Profile{}, errors.Join(miss, readmodel.ErrProfileLookupCompletedMiss)
			}
			// A policy-filtered reader keeps the legacy miss even when the
			// allowed relay attempt completed. Do not expose policy eligibility.
			fallbackErr = nil
		}
		if fallbackErr != nil {
			lastErr = fallbackErr
			if budgetCtx.Err() != nil {
				break
			}
			continue
		}
		profile, ok := foundByPubkey[normalized]
		if ok {
			fallbackSpan.End(nil)
			observeFallbackResultByEntity(fallbackEntityProfile, fallbackResultHit, time.Since(started))
			s.persistFallbackProfile(ctx, profile)
			observeDirectLookup(ctx, fallbackEntityProfile, "relay_hit")
			return profile.Profile, nil
		}
		if readmodel.DirectLookupCaller(ctx, fallbackEntityProfile) != "" || readmodel.WantsExactSearchStatus(ctx) {
			lastErr = nil
		}
		if budgetCtx.Err() != nil {
			break
		}
	}
	fallbackSpan.End(lastErr)
	if lastErr != nil {
		observeFallbackResultByEntity(fallbackEntityProfile, fallbackResultError, time.Since(started))
		return Profile{}, directFallbackFailure(ctx, "profile_by_pubkey", fallbackEntityProfile, normalized, lastErr, miss)
	}
	observeFallbackResultByEntity(fallbackEntityProfile, fallbackResultMiss, time.Since(started))
	observeDirectLookup(ctx, fallbackEntityProfile, "relay_miss")
	return Profile{}, miss
}

func (s profileService) GetProfiles(ctx context.Context, pubkeys []string) (UserInfosResult, error) {
	canonicalized := make([]string, 0, len(pubkeys))
	for _, pubkey := range pubkeys {
		if canonical := CanonicalizePubkey(pubkey); canonical != "" {
			canonicalized = append(canonicalized, canonical)
			continue
		}
		if trimmed := strings.TrimSpace(pubkey); trimmed != "" {
			canonicalized = append(canonicalized, trimmed)
		}
	}
	normalized := normalizeUniqueStrings(canonicalized)
	if len(normalized) == 0 {
		return UserInfosResult{}, fmt.Errorf("pubkeys must include at least one non-empty value")
	}
	origin := string(readmodel.LookupOriginFrom(ctx))
	metrics.AddLookupBatchKeys(fallbackEntityProfile, origin, "started", len(normalized))
	profilesByPubkey, err := s.reader.GetProfilesByPubkeys(ctx, normalized)
	if err != nil {
		metrics.AddLookupBatchKeys(fallbackEntityProfile, origin, "local_error", len(normalized))
		observeInitialLocal(ctx, readmodel.FallbackProfileBatch, err)
		observePrimalLookup(ctx, readmodel.FallbackProfileBatch, "local_error")
		return UserInfosResult{}, err
	}
	missing := make([]string, 0)
	for _, pubkey := range normalized {
		if _, ok := profilesByPubkey[pubkey]; ok {
			continue
		}
		missing = append(missing, pubkey)
	}
	metrics.AddLookupBatchKeys(fallbackEntityProfile, origin, "local_hit", len(normalized)-len(missing))
	if len(missing) == 0 {
		metrics.ObserveLookupLocal("profile_batch", true)
		observeInitialLocal(ctx, readmodel.FallbackProfileBatch, nil)
		observePrimalLookup(ctx, readmodel.FallbackProfileBatch, "local_hit")
	} else {
		metrics.ObserveLookupLocal("profile_batch", false)
		observeInitialLocal(ctx, readmodel.FallbackProfileBatch, readmodel.ErrNotFound)
		if s.fallback == nil {
			metrics.AddLookupBatchKeys(fallbackEntityProfile, origin, "fallback_disabled", len(missing))
			observePrimalLookup(ctx, readmodel.FallbackProfileBatch, "fallback_disabled")
		}
	}
	if len(missing) > 0 && s.fallback != nil {
		allowedPubkeys, allTrusted := s.policy.admitProfiles(ctx, missing, fallbackLookupDirect)
		metrics.AddLookupBatchKeys(fallbackEntityProfile, origin, "policy_miss", len(missing)-len(allowedPubkeys))
		if len(allowedPubkeys) == 0 {
			observePrimalLookup(ctx, readmodel.FallbackProfileBatch, "policy_miss")
			goto buildResult
		}
		maxAttempts, maxTimeBudget := s.policy.executionBounds(!allTrusted)
		started := time.Now()
		ctx = readmodel.WithFallbackSurface(ctx, readmodel.FallbackProfileBatch)
		fallbackCtx, fallbackSpan := traceutil.StartSpan(ctx, "query.get_profile_batch.fallback", traceutil.KV("fallback.surface", "profile_batch"))
		budgetCtx, cancel := withFallbackTimeBudget(fallbackCtx, maxTimeBudget)
		defer cancel()

		remaining := append([]string(nil), allowedPubkeys...)
		fallbackProfiles := make(map[string]readmodel.ObservedProfile, len(allowedPubkeys))
		var lastErr error
		for attempt := 0; attempt < maxAttempts && len(remaining) > 0; attempt++ {
			observeFallbackAttemptByEntity(fallbackEntityProfile)
			attemptProfiles, fallbackErr := s.fallback.FetchProfilesByPubkeys(budgetCtx, remaining)
			if fallbackErr != nil {
				lastErr = fallbackErr
				if budgetCtx.Err() != nil {
					break
				}
				continue
			}
			nextRemaining := make([]string, 0, len(remaining))
			for _, pubkey := range remaining {
				profile, ok := attemptProfiles[pubkey]
				if !ok {
					nextRemaining = append(nextRemaining, pubkey)
					continue
				}
				fallbackProfiles[pubkey] = profile
			}
			remaining = nextRemaining
			if budgetCtx.Err() != nil {
				break
			}
		}

		if lastErr == nil {
			metrics.AddLookupBatchKeys(fallbackEntityProfile, origin, "relay_hit", len(fallbackProfiles))
			metrics.AddLookupBatchKeys(fallbackEntityProfile, origin, "relay_unconfirmed", len(allowedPubkeys)-len(fallbackProfiles))
		}
		fallbackSpan.End(lastErr)
		if lastErr != nil {
			metrics.AddLookupBatchKeys(fallbackEntityProfile, origin, fallbackFailureResult(lastErr), len(allowedPubkeys))
			observePrimalLookup(ctx, readmodel.FallbackProfileBatch, fallbackFailureResult(lastErr))
			observeFallbackResultByEntity(fallbackEntityProfile, fallbackResultError, time.Since(started))
			logFallbackBatchInfraFailure(ctx, "profile_batch", fallbackEntityProfile, missing, lastErr, true)
		} else if len(fallbackProfiles) == 0 {
			observePrimalLookup(ctx, readmodel.FallbackProfileBatch, "relay_unconfirmed")
			observeFallbackResultByEntity(fallbackEntityProfile, fallbackResultMiss, time.Since(started))
		} else {
			recovered := 0
			for _, pubkey := range missing {
				if _, ok := fallbackProfiles[pubkey]; ok {
					recovered++
				}
			}
			if recovered == 0 {
				observePrimalLookup(ctx, readmodel.FallbackProfileBatch, "relay_unconfirmed")
				observeFallbackResultByEntity(fallbackEntityProfile, fallbackResultMiss, time.Since(started))
			} else {
				result := "relay_partial"
				if recovered == len(missing) {
					result = "relay_hit"
				}
				observePrimalLookup(ctx, readmodel.FallbackProfileBatch, result)
				observeFallbackResultByEntity(fallbackEntityProfile, fallbackResultHit, time.Since(started))
			}
			for pubkey, profile := range fallbackProfiles {
				profilesByPubkey[pubkey] = profile.Profile
				s.persistFallbackProfile(ctx, profile)
			}
		}
	}
buildResult:
	out := UserInfosResult{
		Profiles:       make([]Profile, 0, len(profilesByPubkey)),
		MissingPubkeys: make([]string, 0),
	}
	for _, pubkey := range normalized {
		profile, ok := profilesByPubkey[pubkey]
		if !ok {
			out.MissingPubkeys = append(out.MissingPubkeys, pubkey)
			continue
		}
		out.Profiles = append(out.Profiles, profile)
	}
	return out, nil
}

func (s profileService) GetProfilePublicSummary(ctx context.Context, pubkey string) (ProfilePublicSummary, error) {
	ctx = readmodel.WithFallbackSurface(ctx, readmodel.FallbackProfileSummary)
	profile, err := s.GetProfile(ctx, pubkey)
	if err != nil {
		return ProfilePublicSummary{}, err
	}
	stats, err := s.reader.GetProfilePublicStatsByPubkey(ctx, profile.Pubkey)
	if err != nil {
		return ProfilePublicSummary{}, err
	}
	return ProfilePublicSummary{
		Profile: profile,
		Stats:   stats,
	}, nil
}

func (s Service) GetProfile(ctx context.Context, pubkey string) (out Profile, err error) {
	ctx, span := traceutil.StartSpan(ctx, "query.get_profile")
	defer func() { span.End(err) }()
	return profileService{reader: s.reader, fallback: s.fallback, persister: s.fallbackPersister, policy: s.fallbackPolicy()}.GetProfile(ctx, pubkey)
}

func (s Service) GetProfilePublicSummary(ctx context.Context, pubkey string) (out ProfilePublicSummary, err error) {
	ctx, span := traceutil.StartSpan(ctx, "query.get_profile_public_summary")
	defer func() { span.End(err) }()
	out, err = profileService{reader: s.reader, fallback: s.fallback, persister: s.fallbackPersister, policy: s.fallbackPolicy()}.GetProfilePublicSummary(ctx, pubkey)
	if err != nil {
		return ProfilePublicSummary{}, err
	}
	summary, trustErr := s.GetTrustSummary(ctx, out.Profile.Pubkey)
	if trustErr == nil {
		out.TrustSummary = &summary
	} else if !IsUnsupportedCapability(trustErr) {
		// Unexpected trust lookup failures should not fail the profile summary;
		// omit the optional field and keep the core payload intact.
		slog.Warn("profile_trust_summary_failed",
			"pubkey", out.Profile.Pubkey,
			"error", trustErr.Error(),
		)
	}
	return out, nil
}

func (s profileService) persistFallbackProfile(_ context.Context, profile readmodel.ObservedProfile) {
	if s.persister == nil {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := s.persister.PersistFallbackProfile(ctx, profile); err != nil {
			slog.Warn("persist_fallback_profile_failed",
				"pubkey", profile.Pubkey,
				"error", err.Error(),
			)
		} else {
			slog.Info("persist_fallback_profile_ok", "pubkey", profile.Pubkey)
		}
	}()
}

func (s Service) GetContactList(ctx context.Context, pubkey string) (ContactList, error) {
	return s.reader.GetContactListByPubkey(ctx, pubkey)
}

func (s Service) GetRelayList(ctx context.Context, pubkey string) (RelayList, error) {
	return s.reader.GetRelayListByPubkey(ctx, pubkey)
}

func (s Service) ReadFollowEvidence(ctx context.Context, pairs []readmodel.FollowPair) ([]readmodel.FollowEvidence, error) {
	if r := s.capabilities.social.followEvidence; r != nil {
		return r.ReadFollowEvidence(ctx, pairs)
	}
	return nil, unsupportedCapabilityError("relationship evidence")
}

func (s Service) RevalidateFollowWitnesses(ctx context.Context, witnesses []readmodel.FollowWitness) (readmodel.FollowWitnessValidation, error) {
	if r := s.capabilities.social.followWitness; r != nil {
		return r.RevalidateFollowWitnesses(ctx, witnesses)
	}
	return readmodel.FollowWitnessValidation{}, unsupportedCapabilityError("relationship witness revalidation")
}

func (s Service) ReadMutualCandidatePage(ctx context.Context, req readmodel.MutualCandidateRequest) (readmodel.MutualCandidatePage, error) {
	if r := s.capabilities.social.mutualCandidates; r != nil {
		return r.ReadMutualCandidatePage(ctx, req)
	}
	return readmodel.MutualCandidatePage{}, unsupportedCapabilityError("mutual candidate pagination")
}

func (s Service) RevalidateMutualFollowWitnesses(ctx context.Context, owner, eventID string, witnesses []readmodel.FollowWitness) (readmodel.FollowWitnessValidation, error) {
	if r := s.capabilities.social.mutualCandidates; r != nil {
		return r.RevalidateMutualFollowWitnesses(ctx, owner, eventID, witnesses)
	}
	return readmodel.FollowWitnessValidation{}, unsupportedCapabilityError("complete mutual roster revalidation")
}

func (s Service) IsUserFollowing(ctx context.Context, followerPubkey string, followedPubkey string) (bool, error) {
	if r := s.capabilities.social.userFollowing; r != nil {
		return r.IsUserFollowing(ctx, followerPubkey, followedPubkey)
	}
	return false, unsupportedCapabilityError("is user following")
}

func (s Service) GetMutualFollows(ctx context.Context, leftPubkey string, rightPubkey string, limit int) ([]string, error) {
	if r := s.capabilities.social.mutualFollows; r != nil {
		return r.GetMutualFollows(ctx, leftPubkey, rightPubkey, limit)
	}
	return nil, unsupportedCapabilityError("mutual follows")
}
