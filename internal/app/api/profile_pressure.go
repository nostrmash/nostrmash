package appapi

import (
	"errors"

	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// The primary workload includes single and batch submissions. Only caller_busy
// precedes every receipt attempt, including provenance follow-ups. The signed
// winner comes from lookupTargets. Lack of a marker does not imply eligibility.
func (p profilePersistence) observeCallerPressure(v readmodel.ObservedProfile, err error) {
	if p.pressure == nil || v.Bridged || len(v.Pubkey) != 64 || len(v.MetadataEventID) != 64 ||
		len(v.RelayObservations) == 0 || len(v.RelayObservations[0].RawJSON) == 0 {
		return
	}
	if reason, _ := hydration.LookupAdmissionFailure(err); reason != "caller_busy" {
		return
	}
	// Keep the first refused version until a direct return or expiry. Do not
	// replace it on another refusal, even if a newer version is observed.
	p.pressure.enroll(v.Pubkey, "profile_caller_pressure", v.MetadataEventID, v.MetadataCreatedAt, 0, len(v.RelayObservations[0].RawJSON))
}

// No eligibility query on an uncommitted opportunity. A later write by any
// source can supply a local result. None of these dispositions credits a save.
func observedProfileVersion(key string, local readmodel.Profile, err error, entry returnEntry, id string) string {
	switch {
	case errors.Is(err, readmodel.ErrNotFound):
		return "observed_local_miss"
	case err != nil || local.Pubkey != key || len(local.MetadataEventID) != 64:
		return "local_error"
	case local.MetadataEventID == id && local.MetadataCreatedAt == entry.created:
		return "observed_local_hit"
	case local.MetadataEventID == id:
		return "local_error"
	case profileAhead(local.MetadataCreatedAt, local.MetadataEventID, entry.created, id):
		return "observed_newer_local_hit"
	default:
		return "observed_stale_version"
	}
}
