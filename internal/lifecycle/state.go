package lifecycle

import (
	"errors"
	"fmt"
	"slices"
)

type StateScope string

const (
	BroadScope            StateScope = "broad"
	ActiveScope           StateScope = "active"
	ActiveProtectedScope  StateScope = "active_and_protected"
	TrustPrioritizedScope StateScope = "trust_prioritized"
	CreatorScope          StateScope = "creator_prioritized"
	BudgetedScope         StateScope = "budgeted_subset"
	LookupScope           StateScope = "on_demand"
)

type DormantMode string

const (
	FullDormant    DormantMode = "full"
	ReducedDormant DormantMode = "reduced"
	SignedDormant  DormantMode = "signed_only"
)

type ActivityPolicy struct {
	SignalVersion        int `json:"signal_version"`
	FreshDeliveryMinutes int `json:"fresh_delivery_minutes"`
	FutureSkewSeconds    int `json:"future_skew_seconds"`
	MinimumResidenceDays int `json:"minimum_residence_days"`
}

type StateFamilyPolicy struct {
	Inactivity      Horizon     `json:"inactivity"`
	Quiet           Horizon     `json:"quiet"`
	Dormant         DormantMode `json:"dormant"`
	AcquireScope    StateScope  `json:"acquire_scope"`
	ProjectionScope StateScope  `json:"projection_scope"`
}

// OptionalStateBudget is a preview ceiling for incremental optional work.
// Existing authorities, safety work and product commitments are separate.
type OptionalStateBudget struct {
	ProfileBytes *int64 `json:"profile_bytes,omitempty"`
	GraphBytes   *int64 `json:"graph_bytes,omitempty"`
}

type StateManifest struct {
	Activity *ActivityPolicy      `json:"activity,omitempty"`
	Profile  *StateFamilyPolicy   `json:"profile,omitempty"`
	Graph    *StateFamilyPolicy   `json:"graph,omitempty"`
	Budget   *OptionalStateBudget `json:"optional_budget,omitempty"`
}

type StatePolicy struct {
	Activity ActivityPolicy       `json:"activity"`
	Profile  StateFamilyPolicy    `json:"profile"`
	Graph    StateFamilyPolicy    `json:"graph"`
	Budget   *OptionalStateBudget `json:"optional_budget,omitempty"`
}

func resolveState(m *StateManifest, p Effective) (*StatePolicy, error) {
	trial := StateFamilyPolicy{Inactivity: days(365), Quiet: days(90), Dormant: ReducedDormant,
		AcquireScope: BroadScope, ProjectionScope: BroadScope}
	switch p.Preset {
	case Compact:
		trial.Inactivity, trial.Quiet = days(180), days(60)
	case Archive:
		trial.Inactivity = Horizon{Mode: Unlimited}
		trial.Quiet = Horizon{Mode: NotApplicable}
		trial.Dormant = FullDormant
	}
	s := &StatePolicy{Activity: ActivityPolicy{SignalVersion: 1, FreshDeliveryMinutes: 48 * 60, FutureSkewSeconds: 60, MinimumResidenceDays: 7},
		Profile: trial, Graph: trial}
	// Resolve distinct horizons so callers do not share mutable day pointers.
	s.Graph.Inactivity = copyHorizon(trial.Inactivity)
	s.Graph.Quiet = copyHorizon(trial.Quiet)
	if m != nil {
		if m.Activity != nil {
			s.Activity = *m.Activity
		}
		s.Profile = overrideStateFamily(s.Profile, m.Profile)
		s.Graph = overrideStateFamily(s.Graph, m.Graph)
		if m.Budget != nil {
			s.Budget = m.Budget
		}
	}
	if s.Activity.SignalVersion != 1 || s.Activity.FreshDeliveryMinutes < 1 || s.Activity.FreshDeliveryMinutes > 7*24*60 ||
		s.Activity.FutureSkewSeconds < 0 || s.Activity.FutureSkewSeconds > 300 ||
		s.Activity.MinimumResidenceDays < 1 || s.Activity.MinimumResidenceDays > 36525 {
		return nil, errors.New("unsupported current-state activity version, freshness or residence")
	}
	var profileFunded, graphFunded bool
	if s.Budget != nil {
		var remaining = p.Capacity.PostgresBytes
		for _, limit := range []*int64{s.Budget.ProfileBytes, s.Budget.GraphBytes} {
			if limit != nil {
				if *limit <= 0 || *limit > remaining {
					return nil, errors.New("optional profile and graph budgets require positive bytes within the PostgreSQL ceiling")
				}
				remaining -= *limit
			}
		}
		profileFunded = s.Budget.ProfileBytes != nil
		graphFunded = s.Budget.GraphBytes != nil
		if !profileFunded && !graphFunded {
			return nil, errors.New("optional state budget requires at least one family")
		}
	}
	for _, item := range []struct {
		name   string
		plan   StateFamilyPolicy
		funded bool
	}{{"profile", s.Profile, profileFunded}, {"graph", s.Graph, graphFunded}} {
		if err := validateStateFamily(item.plan, item.funded); err != nil {
			return nil, fmt.Errorf("state.%s: %w", item.name, err)
		}
		if p.Features[Primal] && (item.plan.AcquireScope != BroadScope || item.plan.ProjectionScope != BroadScope) {
			return nil, fmt.Errorf("state.%s: reduced scope requires a coverage-aware replacement for Primal compatibility", item.name)
		}
	}
	if p.Retention[Superseded].Mode == Unlimited {
		for _, kind := range []int{0, 3, 10002} {
			if p.Acquisition[kind] == CurrentState {
				return nil, fmt.Errorf("kind %d: current_state can omit signed revisions required by unlimited superseded retention", kind)
			}
		}
	}
	return s, nil
}

func copyHorizon(h Horizon) Horizon {
	if h.Days != nil {
		return days(*h.Days)
	}
	return h
}

func overrideStateFamily(defaults StateFamilyPolicy, override *StateFamilyPolicy) StateFamilyPolicy {
	if override == nil {
		return defaults
	}
	if override.Inactivity.Mode != "" || override.Inactivity.Days != nil {
		defaults.Inactivity = override.Inactivity
	}
	if override.Quiet.Mode != "" || override.Quiet.Days != nil {
		defaults.Quiet = override.Quiet
	}
	if override.Dormant != "" {
		defaults.Dormant = override.Dormant
	}
	if override.AcquireScope != "" {
		defaults.AcquireScope = override.AcquireScope
	}
	if override.ProjectionScope != "" {
		defaults.ProjectionScope = override.ProjectionScope
	}
	return defaults
}

func validateStateFamily(p StateFamilyPolicy, budgeted bool) error {
	for _, h := range []Horizon{p.Inactivity, p.Quiet} {
		switch h.Mode {
		case Finite:
			if h.Days == nil || *h.Days < 1 || *h.Days > 36525 {
				return errors.New("finite state horizons require 1–36525 days")
			}
		case Unlimited, Inherited, NotApplicable:
			if h.Days != nil {
				return errors.New("days only applies to finite state horizons")
			}
		default:
			return errors.New("state horizons must be finite, unlimited, inherited or inapplicable")
		}
	}
	if p.Inactivity.Mode == Finite && p.Quiet.Mode == Finite && *p.Quiet.Days > *p.Inactivity.Days {
		return errors.New("quiet horizon cannot exceed the inactivity horizon")
	}
	if p.Dormant != FullDormant && p.Dormant != ReducedDormant && p.Dormant != SignedDormant {
		return errors.New("unsupported dormant representation")
	}
	for _, scope := range []StateScope{p.AcquireScope, p.ProjectionScope} {
		if !slices.Contains([]StateScope{BroadScope, ActiveScope, ActiveProtectedScope, TrustPrioritizedScope, CreatorScope, BudgetedScope, LookupScope}, scope) {
			return errors.New("unsupported current-state scope")
		}
		if scope == BudgetedScope && !budgeted {
			return errors.New("budgeted scope requires an explicit optional byte budget")
		}
	}
	return nil
}
