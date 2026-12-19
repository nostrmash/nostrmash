package lifecycle

type OptionalStateFamily string

const (
	OptionalProfiles OptionalStateFamily = "profiles"
	OptionalGraph    OptionalStateFamily = "graph_edges"
)

// OptionalCapacity is an observed cut from the same lifecycle generation.
// All byte margins are net of ordinary commitments and required evidence.
// Outstanding belongs only to this optional family.
type OptionalCapacity struct {
	Generation       uint64
	PolicyDigest     string
	Permitting       bool
	Allocated        int64
	Outstanding      int64
	DurableMargin    int64
	HostMargin       int64
	RecoveryMargin   int64
	TransitionMargin int64
}

type BudgetOutcome struct {
	Status     string `json:"status"`
	UnmetBytes int64  `json:"unmet_bytes,omitempty"`
}

// PreviewOptionalState is a read-only estimate for a complete proposed state
// bundle, including signed proof, indexes, work and recovery overhead. It can
// neither settle a commitment nor affect ingestion authority.
func (p Effective) PreviewOptionalState(family OptionalStateFamily, estimatedBytes int64, capacity OptionalCapacity) BudgetOutcome {
	if p.State == nil || p.State.Budget == nil {
		return BudgetOutcome{Status: "unconfigured"}
	}
	var limit *int64
	switch family {
	case OptionalProfiles:
		limit = p.State.Budget.ProfileBytes
	case OptionalGraph:
		limit = p.State.Budget.GraphBytes
	}
	if limit == nil {
		return BudgetOutcome{Status: "unconfigured"}
	}
	if estimatedBytes <= 0 || capacity.Allocated < 0 || capacity.Outstanding < 0 ||
		capacity.Generation != p.Generation || capacity.PolicyDigest != p.Digest || !capacity.Permitting {
		return BudgetOutcome{Status: "held"}
	}
	remaining := max(0, *limit-capacity.Allocated)
	familyFree := max(0, remaining-capacity.Outstanding)
	available := max(0, min(familyFree, capacity.DurableMargin, capacity.HostMargin, capacity.RecoveryMargin, capacity.TransitionMargin))
	if estimatedBytes > available {
		return BudgetOutcome{Status: "unfunded", UnmetBytes: estimatedBytes - available}
	}
	return BudgetOutcome{Status: "fits_preview"}
}
