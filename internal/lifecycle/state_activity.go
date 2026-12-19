package lifecycle

import "time"

type StateObligation string

const (
	AuthorRelevance  StateObligation = "author"
	ProfileRelevance StateObligation = "profile_display"
	GraphRelevance   StateObligation = "graph_source"
	RouteRelevance   StateObligation = "relay_routing"
)

type SemanticChange string

const (
	MeaningfullyChanged SemanticChange = "changed"
	Unchanged           SemanticChange = "unchanged"
	ComparisonUnknown   SemanticChange = "unknown"
)

// StateReceipt comes from verified intake after a local commit. A semantic
// comparison must describe the selected signed state, with known coverage.
// An origin receipt, relay acknowledgement or a reconstructed projection
// never establishes a first committed action.
type StateReceipt struct {
	Kind               int
	Path               AcquisitionPath
	Public             bool
	FirstCommit        bool
	LiveObservation    bool
	CoveredGraphSource bool
	AuthoredAt         time.Time
	AcceptedAt         time.Time
	Change             SemanticChange
}

type StateActivity struct {
	At          time.Time         `json:"at"`
	Obligations []StateObligation `json:"obligations"`
}

// ClassifyActivity classifies evidence for shadow evaluation. Lookup residence and
// producer obligations are accounted by their own owners.
func (p StatePolicy) ClassifyActivity(receipt StateReceipt) (StateActivity, bool) {
	if p.Activity.SignalVersion != 1 || !receipt.Public || !receipt.FirstCommit || !receipt.LiveObservation ||
		(receipt.Path != Background && receipt.Path != Publication) || receipt.AuthoredAt.IsZero() || receipt.AcceptedAt.IsZero() ||
		receipt.AuthoredAt.Sub(receipt.AcceptedAt) > time.Duration(p.Activity.FutureSkewSeconds)*time.Second ||
		receipt.AcceptedAt.Sub(receipt.AuthoredAt) > time.Duration(p.Activity.FreshDeliveryMinutes)*time.Minute {
		return StateActivity{}, false
	}
	var result StateActivity
	switch receipt.Kind {
	case 1, 1111:
		result.Obligations = []StateObligation{AuthorRelevance, ProfileRelevance}
		if receipt.CoveredGraphSource {
			result.Obligations = append(result.Obligations, GraphRelevance)
		}
	case 0, 3, 10002:
		if receipt.Change != MeaningfullyChanged {
			return StateActivity{}, false
		}
		switch receipt.Kind {
		case 0:
			result.Obligations = []StateObligation{ProfileRelevance}
		case 3:
			result.Obligations = []StateObligation{GraphRelevance}
		case 10002:
			result.Obligations = []StateObligation{RouteRelevance}
		}
	default:
		return StateActivity{}, false
	}
	result.At = receipt.AuthoredAt.UTC()
	if receipt.AcceptedAt.Before(result.At) {
		result.At = receipt.AcceptedAt.UTC()
	}
	return result, true
}

type Eligibility string

const (
	StateUnknown   Eligibility = "unknown"
	StateCurrent   Eligibility = "active_in_scope"
	StateDormant   Eligibility = "dormant_in_scope"
	StateEligible  Eligibility = "eligible_in_scope"
	StateProtected Eligibility = "protected"
	StateHeld      Eligibility = "held"
)

// StateCoverage is evidence for one obligation and one policy generation.
// Untrusted or incomplete custody should leave Reconciled false. Inactivity
// is evaluated only within the observed scope, with a fixed as-of time.
type StateCoverage struct {
	Generation     uint64
	PolicyDigest   string
	ContinuousFrom time.Time
	Watermark      time.Time
	LastMeaningful time.Time
	ResidentFrom   time.Time
	Reconciled     bool
	Pending        bool
	Protected      bool
}

func (p Effective) AssessState(obligation StateObligation, asOf time.Time, evidence StateCoverage) Eligibility {
	if p.State == nil || evidence.Generation != p.Generation || evidence.PolicyDigest != p.Digest || asOf.IsZero() {
		return StateUnknown
	}
	var family StateFamilyPolicy
	switch obligation {
	case ProfileRelevance:
		family = p.State.Profile
	case GraphRelevance:
		family = p.State.Graph
	default:
		return StateUnknown
	}
	if evidence.Protected {
		return StateProtected
	}
	if evidence.Pending || !evidence.Reconciled {
		return StateHeld
	}
	if evidence.LastMeaningful.IsZero() || evidence.LastMeaningful.After(asOf) || evidence.ContinuousFrom.IsZero() ||
		evidence.ResidentFrom.IsZero() || evidence.ResidentFrom.After(asOf) || evidence.Watermark.Before(asOf) {
		return StateUnknown
	}
	clock := evidence.LastMeaningful
	if evidence.ContinuousFrom.After(clock) {
		clock = evidence.ContinuousFrom
	}
	if clock.After(asOf) {
		return StateUnknown
	}
	if elapsedStateHorizon(asOf, clock, family.Inactivity) && asOf.Sub(evidence.ResidentFrom) >=
		time.Duration(p.State.Activity.MinimumResidenceDays)*24*time.Hour {
		return StateEligible
	}
	if elapsedStateHorizon(asOf, clock, family.Quiet) {
		return StateDormant
	}
	if evidence.LastMeaningful.Before(evidence.ContinuousFrom) {
		return StateUnknown
	}
	return StateCurrent
}

func elapsedStateHorizon(asOf, clock time.Time, h Horizon) bool {
	return h.Mode == Finite && h.Days != nil && asOf.Sub(clock) >= time.Duration(*h.Days)*24*time.Hour
}
