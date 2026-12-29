package appapi

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// Only the direct profile endpoints can consume a sample. Other local reads,
// including enrichment, must not turn a single page into two observations.
type profilePersistence struct {
	client interface {
		PersistFallbackProfile(context.Context, readmodel.ObservedProfile) error
	}
	cohort   *returnCohort
	pressure *returnCohort
	visible  func(context.Context, string, string, int64) (bool, error)
}

func (p profilePersistence) persistRefresh(ctx context.Context, profile readmodel.ObservedProfile) error {
	return p.PersistFallbackProfile(readmodel.WithAdmissionWorkload(ctx, readmodel.AdmissionProfileRefresh), profile)
}

func (p profilePersistence) PersistFallbackProfile(ctx context.Context, profile readmodel.ObservedProfile) error {
	lane := readmodel.AdmissionPrimaryProfile
	if readmodel.AdmissionWorkloadFrom(ctx) == readmodel.AdmissionProfileRefresh {
		lane = readmodel.AdmissionProfileRefresh
	}
	err := p.client.PersistFallbackProfile(readmodel.WithAdmissionInsertionObserver(ctx, func() {
		// The writer verified the signed identity. Copy only its version and expiry.
		for _, receipt := range profile.RelayObservations {
			var raw struct {
				ID      string
				Pubkey  string
				Kind    int
				Tags    [][]string
				Created int64 `json:"created_at"`
			}
			if json.Unmarshal(receipt.RawJSON, &raw) != nil || raw.Kind != 0 || raw.ID != profile.MetadataEventID || raw.Pubkey != profile.Pubkey || raw.Created != profile.MetadataCreatedAt {
				continue
			}
			var expiry int64
			if attr := nostr.ParseEventAttributes(raw.ID, raw.Tags); attr.ExpiresAt != nil {
				expiry = *attr.ExpiresAt
			}
			p.cohort.enroll(raw.Pubkey, string(lane), raw.ID, raw.Created, expiry, len(receipt.RawJSON))
			return
		}
	}), profile)
	if err != nil && lane == readmodel.AdmissionPrimaryProfile {
		p.observeCallerPressure(profile, err)
	}
	return err
}

// Same tie order as latestMetadataIsNewer and the canonical reader.
func profileAhead(created int64, id string, otherCreated int64, otherID string) bool {
	return created > otherCreated || created == otherCreated && id < otherID
}

func (p profilePersistence) ObserveLocalProfile(ctx context.Context, key string, profile readmodel.Profile, err error) {
	started := readmodel.DirectLookupStarted(ctx)
	if entry, id, ok := p.pressure.take(key, started); ok {
		result := observedProfileVersion(key, profile, err, entry, id)
		p.pressure.finish(entry, result, p.pressure.now())
		return
	}
	entry, id, ok := p.cohort.take(key, started)
	if !ok {
		return
	}
	result := p.returnResult(ctx, key, profile, err, entry, id)
	p.cohort.finish(entry, result, p.cohort.now())
}

func (p profilePersistence) returnResult(ctx context.Context, key string, profile readmodel.Profile, err error, entry returnEntry, id string) string {
	if err != nil && !errors.Is(err, readmodel.ErrNotFound) {
		return "local_error"
	}
	if entry.expiration != 0 && entry.expiration <= p.cohort.now().Unix() {
		return "expired"
	}
	bounded, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	visible, readErr := p.visible(bounded, key, id, entry.created)
	if readErr != nil {
		return "eligibility_unknown"
	}
	if !visible {
		return "withheld_or_unproven"
	}
	switch {
	case err != nil:
		return "eligible_local_miss"
	case profile.Pubkey != key || len(profile.MetadataEventID) != 64:
		return "local_error"
	case profile.MetadataEventID == id && profile.MetadataCreatedAt == entry.created:
		return "eligible_local_hit"
	case profile.MetadataEventID == id:
		return "local_error"
	case profileAhead(profile.MetadataCreatedAt, profile.MetadataEventID, entry.created, id):
		return "eligible_newer_local_hit"
	default:
		return "eligible_stale_version"
	}
}
