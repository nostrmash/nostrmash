package relayintel

import "slices"

const applicationContract = "relay-config-v1"

type EventCoordinate struct {
	Kind   int    `json:"kind"`
	Pubkey string `json:"pubkey"`
	DTag   string `json:"d_tag,omitempty"`
}

// DeletionEvidence reports locally known or request-supplied tombstones.
// An ID deletion only covers the matching event. A coordinate deletion
// covers versions at or below its timestamp.
type DeletionEvidence struct {
	CoordinateDeletedAt int64  `json:"coordinate_deleted_at,omitempty"`
	TargetEventID       string `json:"target_event_id,omitempty"`
	TargetCreatedAt     int64  `json:"target_created_at,omitempty"`
	TargetDeletedAt     int64  `json:"target_deleted_at,omitempty"`
}

type PublicSource struct {
	State     string            `json:"state"`
	EventID   string            `json:"event_id,omitempty"`
	CreatedAt int64             `json:"created_at,omitempty"`
	Deletion  *DeletionEvidence `json:"deletion,omitempty"`
}

// BlocklistSource describes the applicable kind 10006 independently of its
// memberships. A deleted or missing source still requires an independent
// client-side check of the signed source and deletion evidence.
type BlocklistSource struct {
	PublicSource
	RequiresRefresh bool   `json:"requires_refresh"`
	ReasonCode      string `json:"reason_code,omitempty"`
}

func deletionEvidencePointer(evidence DeletionEvidence) *DeletionEvidence {
	if evidence == (DeletionEvidence{}) {
		return nil
	}
	return &evidence
}

func describeBlocklist(account AccountConfig, resolved map[string]resolvedSource, notes []sourceNote) BlocklistSource {
	role, _ := account.RoleByName(RoleBlocked)
	source := resolved[sourceKey(KindBlockedRelays, "")]
	out := BlocklistSource{PublicSource: describeSource(source, role.Availability, role.EventID, role.CreatedAt)}
	switch out.State {
	case "unreadable", "incomplete":
		out.RequiresRefresh = true
		out.ReasonCode = "blocklist_source_incomplete"
	}
	for _, note := range notes {
		if note.kind == KindBlockedRelays && note.reason.Code == "stale_source" && !out.RequiresRefresh {
			out.RequiresRefresh = true
			out.ReasonCode = "blocklist_source_stale"
		}
	}
	return out
}

func describeSource(source resolvedSource, availability, id string, created int64) PublicSource {
	if availability == "" {
		availability = AvailabilityMissing
	}
	out := PublicSource{State: availability, EventID: id, CreatedAt: created}
	if source.Origin == "" {
		return out
	}
	out.EventID, out.CreatedAt = source.EventID, source.CreatedAt
	switch {
	case source.Origin == "deleted":
		out.State = "deleted"
	case source.State != "":
		out.State = source.State
	}
	out.Deletion = deletionEvidencePointer(source.Deletion)
	return out
}

// PublicConfiguration describes the sources established for this request.
// A missing source is a local observation, with no network-wide claim.
type PublicConfiguration struct {
	Modern          PublicSource `json:"modern"`
	Legacy          PublicSource `json:"legacy"`
	EffectiveSource string       `json:"effective_source"`
	NextOperation   string       `json:"next_operation"`
	Migration       string       `json:"migration"`
}

func describePublicConfiguration(account AccountConfig, resolved map[string]resolvedSource) PublicConfiguration {
	out := PublicConfiguration{
		Modern:          describeSource(resolved[sourceKey(KindPublicRelayList, "")], account.ModernPublic, account.ModernEventID, account.ModernCreatedAt),
		Legacy:          describeSource(resolved[sourceKey(KindLegacyContact, "")], account.LegacyPublic, account.LegacyEventID, account.LegacyCreatedAt),
		EffectiveSource: "none", NextOperation: "creation", Migration: "not_needed",
	}
	switch out.Modern.State {
	case "present", "empty":
		out.EffectiveSource, out.NextOperation = "modern", "replacement"
	case "unreadable", "incomplete":
		out.EffectiveSource, out.NextOperation, out.Migration = "unknown", "refresh", "source_uncertain"
	case "missing", "deleted":
		if out.Modern.State == "deleted" {
			out.NextOperation = "recreation"
		}
		switch out.Legacy.State {
		case "present", "empty":
			out.EffectiveSource = "legacy"
			if out.Legacy.State == "present" {
				out.Migration = "recommended"
			}
		case "unreadable", "incomplete":
			out.EffectiveSource, out.NextOperation, out.Migration = "unknown", "refresh", "source_uncertain"
		}
	}
	return out
}

type EventGroup struct {
	Coordinate                 EventCoordinate   `json:"coordinate"`
	Roles                      []string          `json:"roles"`
	RequestedRoles             []string          `json:"requested_roles"`
	Operation                  string            `json:"operation"`
	Status                     string            `json:"status"`
	StructurallyValid          bool              `json:"structurally_valid"`
	ConstraintsSatisfied       bool              `json:"constraints_satisfied"`
	RequiresScopedRevalidation bool              `json:"requires_scoped_revalidation"`
	MinimumCreatedAt           int64             `json:"minimum_created_at,omitempty"`
	Deletion                   *DeletionEvidence `json:"deletion,omitempty"`
	RequiredActions            []string          `json:"required_actions"`
	Blocking                   []Reason          `json:"blocking_reasons,omitempty"`
	Event                      *UnsignedEvent    `json:"event,omitempty"`
}

func recordEventGroup(proposal *Proposal, account AccountConfig, kind int, dTag string, src resolvedSource, result PatchResult, notes []sourceNote) {
	group := EventGroup{
		Coordinate: EventCoordinate{Kind: kind, Pubkey: account.Pubkey, DTag: dTag},
		Operation:  "none", Status: "unsafe", StructurallyValid: result.Safe && result.Complete,
		ConstraintsSatisfied: true, RequiredActions: []string{},
		Blocking: append([]Reason(nil), result.Blocking...),
	}
	group.Deletion = deletionEvidencePointer(src.Deletion)
	if result.Event != nil {
		group.Operation = result.Event.Change
		group.Event = result.Event
	}
	if result.Unchanged {
		group.Operation, group.Status = "unchanged", "unchanged"
	}
	if result.RequiresRefresh {
		group.Status = "source_refresh_required"
		group.RequiredActions = []string{"refresh_configuration_sources"}
	}
	for _, note := range notes {
		if note.kind == kind && note.dTag == dTag && note.reason.Code == "stale_source" {
			group.Blocking = append(group.Blocking, note.reason)
			group.Status = "source_refresh_required"
			group.RequiredActions = []string{"refresh_configuration_sources"}
			group.Event = nil
		}
	}
	if group.Event != nil {
		group.MinimumCreatedAt = max(int64(0), src.CreatedAt, src.Deletion.CoordinateDeletedAt, src.Deletion.TargetCreatedAt, src.Deletion.TargetDeletedAt) + 1
		group.Status = "ready_for_source_check"
		group.RequiredActions = []string{"check_latest_source", "check_deletions"}
		switch group.Operation {
		case "creation":
			group.Status = "owner_review_required"
			group.RequiredActions = append(group.RequiredActions, "confirm_creation")
		case "recreation":
			group.Status = "owner_review_required"
			group.RequiredActions = append(group.RequiredActions, "confirm_recreation")
		}
		group.RequiredActions = append(group.RequiredActions, "signer_approval")
	}
	proposal.EventGroups = append(proposal.EventGroups, group)
}

func roleGroup(role string, account AccountConfig) (kind int, dTag string) {
	switch role {
	case RolePublicInbox, RolePublicOutbox:
		return KindPublicRelayList, ""
	case RoleKeyPackage:
		if account.KeyPackageDiscovery == "kind_10051_legacy" {
			return KindKeyPackageList, ""
		}
		return KindPublicRelayList, ""
	case RoleBlocked:
		return KindBlockedRelays, ""
	case "private_storage":
		return KindPrivateRelays, ""
	case RoleRelaySet:
		return KindRelaySet, ""
	default:
		kind, _, _ := eventFor(role, account)
		return kind, ""
	}
}

func finishEventGroups(out *PlanResponse, account AccountConfig, requested []string, foldNotes, scopeReasons []Reason) {
	proposal := &out.Proposal
	proposal.ApplicationContract = applicationContract
	if proposal.EventGroups == nil {
		proposal.EventGroups = []EventGroup{}
	}
	for _, role := range requested {
		kind, dTag := roleGroup(role, account)
		i := slices.IndexFunc(proposal.EventGroups, func(group EventGroup) bool {
			return group.Coordinate.Kind == kind && group.Coordinate.DTag == dTag
		})
		if i == -1 {
			status := "constraints_unsatisfied"
			if _, unsupported := skipRole(role); unsupported {
				status = "unsafe"
			}
			proposal.EventGroups = append(proposal.EventGroups, EventGroup{
				Coordinate: EventCoordinate{Kind: kind, Pubkey: account.Pubkey, DTag: dTag},
				Operation:  "none", Status: status, RequiredActions: []string{}, ConstraintsSatisfied: true,
			})
			i = len(proposal.EventGroups) - 1
		}
		group := &proposal.EventGroups[i]
		group.RequestedRoles = append(group.RequestedRoles, role)
	}
	for _, role := range out.Roles {
		kind, dTag := roleGroup(role.Role, account)
		for i := range proposal.EventGroups {
			group := &proposal.EventGroups[i]
			if group.Coordinate.Kind == kind && group.Coordinate.DTag == dTag && !role.Selection.ConstraintsSatisfied {
				group.ConstraintsSatisfied = false
				group.Blocking = append(group.Blocking, role.Selection.Unsatisfied...)
			}
		}
	}
	valid, changed := true, false
	for i := range proposal.EventGroups {
		group := &proposal.EventGroups[i]
		group.Roles = group.RequestedRoles
		if group.Coordinate.Kind == KindPublicRelayList {
			group.Roles = []string{RolePublicInbox, RolePublicOutbox, RoleKeyPackage}
			for _, note := range foldNotes {
				if note.Code == "shared_constraint_conflict" {
					group.ConstraintsSatisfied = false
					group.Blocking = append(group.Blocking, note)
				}
			}
		}
		if len(scopeReasons) > 0 {
			group.ConstraintsSatisfied = false
			group.Blocking = append(group.Blocking, scopeReasons...)
		}
		for _, role := range group.RequestedRoles {
			if _, unsupported := skipRole(role); unsupported {
				group.Status = "unsafe"
				break
			}
			if !group.ConstraintsSatisfied && (group.StructurallyValid || group.Status == "source_refresh_required") {
				group.Status = "constraints_unsatisfied"
			}
		}
		group.RequiresScopedRevalidation = len(proposal.EventGroups) > 1
		switch group.Status {
		case "owner_review_required", "ready_for_source_check":
			changed = true
			if group.Coordinate.Kind == KindPublicRelayList {
				group.RequiredActions = append(group.RequiredActions[:len(group.RequiredActions)-1], "review_shared_configuration", "signer_approval")
			}
		case "unchanged":
			// No event is necessary for this coordinate.
		default:
			valid = false
			group.Event = nil
			if group.Status != "source_refresh_required" {
				group.RequiredActions = []string{}
			}
		}
	}
	proposal.ScopeValidated = valid && changed && out.ConstraintsSatisfied
}

func patchForAccount(input PatchInput, src resolvedSource, resolved map[string]resolvedSource, account AccountConfig, notes []sourceNote) PatchResult {
	refresh := func(code, text string) PatchResult {
		return PatchResult{
			Origin: src.Origin, EventID: src.EventID, CreatedAt: src.CreatedAt, RequiresRefresh: true,
			Blocking: []Reason{{Code: code, Text: text}},
		}
	}
	if input.Truncated {
		switch src.State {
		case "unreadable":
			return refresh("source_unreadable", "The authoritative source could not be loaded or read.")
		default:
			return refresh("source_truncated", "Refresh the complete signed configuration before continuing.")
		}
	}
	if input.AllowCreate && input.ExpectedKind == KindPublicRelayList {
		legacy := resolved[sourceKey(KindLegacyContact, "")]
		if legacy.State == "unreadable" || legacy.State == "incomplete" {
			return refresh("legacy_source_"+legacy.State, "Refresh the signed legacy source before migrating its relay declarations.")
		}
		for _, note := range notes {
			if note.kind == KindLegacyContact && note.reason.Code == "stale_source" {
				return refresh("legacy_source_stale", "Reload the newer legacy source before migrating its relay declarations.")
			}
		}
	}
	result := confirmProposal(Patch(input), input)
	if result.Event == nil {
		return result
	}
	if account.Blocklist.RequiresRefresh {
		return refresh(account.Blocklist.ReasonCode, "Refresh the applicable signed blocklist before applying a relay configuration.")
	}
	// Both roles are written in one public event, including membership
	// carried from a modern or legacy source when only one role is edited.
	if input.ExpectedKind == KindPublicRelayList {
		blocked := roleRelays(account, RoleBlocked)
		for _, relay := range blocked {
			if slices.Contains(input.Inbox, relay.URL) || slices.Contains(input.Outbox, relay.URL) {
				result = rejectProposal(result)
				result.Blocking = []Reason{{Code: "blocked_by_account", Text: "The modern list cannot include a relay on the account's blocklist."}}
				break
			}
		}
	}
	return result
}
