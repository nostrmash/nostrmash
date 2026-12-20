package lifecycle

type AcquisitionPath string

const (
	Background    AcquisitionPath = "background"
	ProfileLookup AcquisitionPath = "profile_lookup"
	EventLookup   AcquisitionPath = "event_lookup"
	Backfill      AcquisitionPath = "backfill"
	Publication   AcquisitionPath = "publication"
)

type Intent string

const (
	CanonicalCandidate Intent = "canonical_candidate"
	CurrentCandidate   Intent = "current_candidate"
	CensusOnly         Intent = "census_only"
	LookupOnly         Intent = "lookup_only"
	SeparateAuthority  Intent = "separately_governed"
	OutsideScope       Intent = "outside_scope"
)

// AcquisitionIntent is a policy assessment. It confers no permissions
// beyond the existing validation, origin, queue and visibility checks.
func (p Effective) AcquisitionIntent(path AcquisitionPath, kind int) Intent {
	switch path {
	case Backfill, Publication:
		return SeparateAuthority
	case Background:
		switch p.Acquisition[kind] {
		case Full:
			return CanonicalCandidate
		case CurrentState:
			return CurrentCandidate
		case Census:
			return CensusOnly
		}
	case EventLookup, ProfileLookup:
		if path == EventLookup && kind != 1 || path == ProfileLookup && kind != 0 {
			return OutsideScope
		}
		switch p.Acquisition[kind] {
		case Full:
			return CanonicalCandidate
		case CurrentState:
			return CurrentCandidate
		case OnDemand:
			return LookupOnly
		}
	}
	return OutsideScope
}

// OptionalSurface separates optional projections from the mandatory bundle.
// Only call at the audited ownership seam. Historic effects, corrections and
// signed storage are independent of this description.
func OptionalSurface(kind int) (Feature, bool) {
	switch kind {
	case 9, 11, 10009, 39000, 39001, 39002, 39003:
		return Communities, true
	case 1311:
		return Live, true
	case 1018, 1068, 9041:
		return PollsGoals, true
	default:
		return "", false
	}
}
