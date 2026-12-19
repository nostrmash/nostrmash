package lifecycle

import (
	"errors"
	"reflect"
)

type Transition struct {
	ReviewAge          []Family  `json:"age_review,omitempty"`
	StopFeatures       []Feature `json:"stop_materialisation_review,omitempty"`
	ChangedKinds       []int     `json:"changed_background_kinds,omitempty"`
	CoverageUnknown    bool      `json:"coverage_unknown"`
	HistoricalBackfill bool      `json:"historical_backfill"`
	AllowExpiry        bool      `json:"allow_expiry"`
	StateReview        bool      `json:"current_state_review,omitempty"`
}

// Compare records where a transition needs evidence. Coverage is unknown
// until measured from the new generation's frontier. Neither assessment nor
// policy extension grants backfill or permission to expire data.
func Compare(old, next Effective) (Transition, error) {
	var result Transition
	if old.Digest == next.Digest {
		return result, nil
	}
	if next.Version != ConfigVersion && next.Version != StateConfigVersion || next.Generation <= old.Generation {
		return result, errors.New("a changed lifecycle policy needs a newer generation")
	}
	result.CoverageUnknown = true
	result.StateReview = !reflect.DeepEqual(old.State, next.State)
	for _, family := range families {
		a, b := old.Retention[family], next.Retention[family]
		if b.Mode == Finite && (a.Mode != Finite || *b.Days < *a.Days) ||
			b.Mode == Inherited && a.Mode != Inherited {
			result.ReviewAge = append(result.ReviewAge, family)
		}
	}
	for _, b := range bundles {
		if old.Features[b.feature] && !next.Features[b.feature] {
			result.StopFeatures = append(result.StopFeatures, b.feature)
		}
	}
	for _, kind := range next.kinds(Full, CurrentState, Census, OnDemand, Disabled) {
		if next.Acquisition[kind] != old.Acquisition[kind] {
			result.ChangedKinds = append(result.ChangedKinds, kind)
		}
	}
	return result, nil
}
