package relayintel

import (
	"maps"
	"slices"
)

func planRoles(req PlanRequest) ([]string, error) {
	roles := req.Roles
	if req.DesiredRelays != nil {
		if len(req.DesiredRelays) == 0 {
			return nil, invalidf("desired_relays must contain at least one role")
		}
		if len(roles) == 0 {
			roles = slices.Sorted(maps.Keys(req.DesiredRelays))
		}
		for role, urls := range req.DesiredRelays {
			if urls == nil || !slices.Contains(roles, role) {
				return nil, invalidf("desired_relays must contain one array for each requested role")
			}
		}
	} else if len(roles) == 0 {
		roles = DefaultOptimizeRoles()
	}
	for _, role := range roles {
		if !knownRole(role) {
			return nil, invalidf("unknown role %q", role)
		}
		if _, ok := req.DesiredRelays[role]; req.DesiredRelays != nil && !ok {
			return nil, invalidf("desired_relays must contain one array for each requested role")
		}
	}
	return unionStrings(roles), nil
}

func (s *Service) prepareManualRelays(role string, urls []string) ([]preparedURL, []Reason) {
	if len(urls) > MaxEndpointsPerEvent {
		return nil, []Reason{{Code: "manual_list_too_large", Text: "A manual role list can contain at most 32 endpoints."}}
	}
	var reasons []Reason
	out := make([]preparedURL, 0, len(urls))
	seen := map[string]bool{}
	for _, raw := range urls {
		item, rejected, err := s.normalizeOne(raw)
		switch {
		case err != nil:
			reasons = append(reasons, Reason{Code: "invalid_endpoint", Text: "A selected endpoint is not a valid URL."})
		case rejected:
			reasons = append(reasons, Reason{Code: "private_rejected", Text: "A selected endpoint is on a network that this deployment does not accept."})
		case !matchesEndpointType(role, item.URL):
			reasons = append(reasons, Reason{Code: "endpoint_role_mismatch", Text: "Use WebSocket URLs for Nostr roles and HTTP URLs for Blossom."})
		case seen[item.URL]:
			reasons = append(reasons, Reason{Code: "duplicate_endpoint", Text: "This role has duplicate endpoints after normalization."})
		default:
			seen[item.URL] = true
			out = append(out, item)
		}
	}
	return out, reasons
}

func matchesEndpointType(role, endpoint string) bool {
	_, _, _, websocket := normalizeNostr(endpoint)
	return websocket == (role != RoleBlossom)
}

func exactSelection(role string, desired []preparedURL, scored map[string]ScoredRelay, members []CohortMember, reasons []Reason) SelectResult {
	selection := SelectResult{ConstraintsSatisfied: len(reasons) == 0, Unsatisfied: reasons, CoverageDefinition: coverageDefinition(role)}
	known := make([]CohortMember, 0, len(members))
	for _, member := range members {
		if member.HasDeclaration && member.Weight > 0 {
			known = append(known, member)
			selection.KnownWeight += member.Weight
		} else {
			selection.UnknownWeight += member.Weight
		}
	}
	chosen := make([]ScoredRelay, 0, len(desired))
	current := make([]ScoredRelay, 0)
	for _, item := range desired {
		chosen = append(chosen, scored[item.URL])
	}
	for _, relay := range scored {
		if relay.Current {
			current = append(current, relay)
		}
	}
	selection.Selected = annotate(chosen, known, selection.KnownWeight)
	selection.DistinctEndpoints = len(chosen)
	selection.CurrentCoverage = round3(coverageOf(current, known, selection.KnownWeight))
	selection.ProposedCoverage = round3(coverageOf(chosen, known, selection.KnownWeight))
	selection.Improvement = round3(selection.ProposedCoverage - selection.CurrentCoverage)
	selection.Redundancy = redundancy(chosen, known, selection.KnownWeight)
	finishDiversity(&selection, chosen)
	return selection
}
