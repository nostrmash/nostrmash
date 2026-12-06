package relayintel

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSearchEvidenceStaysScopedAndExpires(t *testing.T) {
	now := time.Date(2026, 12, 3, 14, 11, 0, 0, time.UTC)
	ok := true
	probe := ProbeSnapshot{At: &now, ConnectOK: &ok, SubscribeOK: &ok, EOSEOK: &ok}
	base := ScoreInput{Role: RoleSearch, Evidence: Evidence{Now: now, Probe: probe}}
	plain := ScoreRelay(base)
	for _, key := range []string{CapSearch, CapWriteAccept, CapWriteRetrieve, CapGiftWrap, CapKeyPackage} {
		if plain.Capabilities[key].Status != StatusUnknown {
			t.Fatalf("ordinary EOSE became %s evidence: %+v", key, plain.Capabilities[key])
		}
	}

	old := now.Add(-NIP11StaleFor - time.Second)
	base.Evidence.NIP11 = &NIP11Facts{OK: true, FetchedAt: old, SupportedNIPs: []int{50}, PaymentRequired: &ok}
	base.PaymentRequired = &ok // Legacy duplicate of the document's payment flag.
	base.FreeOnly = true
	result := ScoreRelay(base)
	if !result.Eligible || result.Capabilities[CapSearch].Status != StatusStale || result.Capabilities[CapPayment].Status != StatusStale {
		t.Fatalf("expired claims still used as current evidence: %+v", result)
	}
	base.Evidence.NIP11.FetchedAt = now
	result = ScoreRelay(base)
	if result.Eligible || result.IneligibleReason != "payment_required" || result.Capabilities[CapSearch].Status != StatusAdvertised {
		t.Fatalf("fresh declaration lost: %+v", result)
	}
	base.PaidAccess = true
	base.Evidence.Observations = []Observation{{Capability: CapSearch, Status: StatusUnsupported, Source: "probe", Confidence: .7, ObservedAt: now}}
	if result = ScoreRelay(base); result.Eligible || result.IneligibleReason != "search_unsupported" {
		t.Fatalf("payment declaration overrode explicit query rejection: %+v", result)
	}
}

func TestPaidAccessDoesNotChangeAuthenticationPreference(t *testing.T) {
	now := time.Date(2026, 12, 3, 14, 11, 0, 0, time.UTC)
	in := ScoreInput{Role: RolePublicOutbox, CohortKnown: true, AuthWrite: "prefer_without", Evidence: Evidence{
		Now:          now,
		Observations: []Observation{{Capability: CapAuthWrite, Status: StatusRestricted, Confidence: .8, ObservedAt: now, Source: "probe"}},
	}}
	without := ScoreRelay(in)
	in.PaidAccess = true
	with := ScoreRelay(in)
	if with.Score == nil || !reflect.DeepEqual(with.Score, without.Score) || !reasonCode(with.Reasons, "auth_penalty") {
		t.Fatalf("paid access changed an authentication preference: before %+v after %+v", without, with)
	}
	in.AuthWrite, in.AuthRead = "reject", "reject"
	if outbox := ScoreRelay(in); outbox.Eligible || outbox.IneligibleReason != "auth_rejected" {
		t.Fatalf("operation-specific restriction was ignored: %+v", outbox)
	}
	in.Role = RoleSearch
	if search := ScoreRelay(in); !search.Eligible {
		t.Fatalf("write authentication leaked into Search: %+v", search)
	}
}

func TestCapRemovalReportsCapEvenWithWeakEvidence(t *testing.T) {
	a := scored("wss://a.example", .499, "a", nil)
	b := scored("wss://b.example", .498, "b", nil)
	a.Current, b.Current = true, true
	a.Confidence, b.Confidence = .533, .533
	selection := Select(SelectRequest{Role: RoleDMInbox, Objective: ObjectiveQuality, Min: 1, Max: 1,
		RetainExisting: true, Hysteresis: .08, QualityBias: .15, Relays: []ScoredRelay{b, a}})
	current := []DeclaredRelay{{URL: a.URL}, {URL: b.URL}}
	byURL := map[string]ScoredRelay{a.URL: a, b.URL: b}
	recs := BuildRecommendations(RoleDMInbox, current, selection, byURL, nil)
	if len(recs) != 2 || recs[0].Action != ActionRemove || recs[0].Current != b.URL ||
		!containsString(recs[0].ReasonCodes, "trimmed_to_cap") || !strings.Contains(recs[0].Text, "maximum of 1") {
		t.Fatalf("the score difference masked the cap decision: %+v", recs)
	}
	now := time.Date(2026, 12, 3, 14, 11, 0, 0, time.UTC)
	connected, missed := true, false
	in := ScoreInput{Role: RoleDMInbox, Evidence: Evidence{Now: now, Probe: ProbeSnapshot{
		At: &now, ConnectOK: &connected, SubscribeOK: &connected, EOSEOK: &missed, HasFailRate: true, FailRate: .05,
	}}}
	failed := ScoreRelay(in)
	if failed.Capabilities[CapRead].Status != StatusFailed {
		t.Fatalf("failed read is not distinguished from unsupported: %+v", failed.Capabilities[CapRead])
	}
	b.Reasons = failed.Reasons
	byURL[b.URL] = b
	recs = BuildRecommendations(RoleDMInbox, current, selection, byURL, nil)
	selection.Selected, _ = keepInvestigations(selection.Selected, recs, byURL)
	if len(selection.Selected) != 2 || recs[0].Action != ActionInvestigate {
		t.Fatalf("a single incomplete read still removed the incumbent: %+v", recs)
	}
}

func TestWeakSearchAdditionExplainsMinimumAndUnverifiedSupport(t *testing.T) {
	candidate := scored("wss://search.example", .65, "search", nil)
	candidate.Capabilities = map[string]Capability{CapSearch: {Status: StatusAdvertised}}
	selection := Select(SelectRequest{Role: RoleSearch, Objective: ObjectiveQuality, Min: 1, Max: 3,
		Hysteresis: .08, QualityBias: .15, Relays: []ScoredRelay{candidate}})
	recs := BuildRecommendations(RoleSearch, nil, selection, map[string]ScoredRelay{candidate.URL: candidate}, nil)
	if len(recs) != 1 || recs[0].Action != ActionAdd || recs[0].Suggested != candidate.URL ||
		!containsString(recs[0].ReasonCodes, "fills_minimum") || !strings.Contains(recs[0].Text, "yet to be verified") {
		t.Fatalf("first-search explanation: %+v", recs)
	}
}

func TestCapDecisionIsIndependentOfPaidAccessWithoutPaymentEvidence(t *testing.T) {
	now := time.Date(2026, 12, 3, 16, 38, 0, 0, time.UTC)
	checked := now.Add(-time.Hour)
	yes := true
	eoseLatency := 22.0
	premiumInput := ScoreInput{Role: RoleDMInbox, CohortKnown: true, Evidence: Evidence{
		Now: now, Probe: ProbeSnapshot{At: &checked, ConnectOK: &yes, SubscribeOK: &yes, EOSEOK: &yes,
			EOSEMs: &eoseLatency, HasFailRate: true},
	}}
	const premium = "wss://premium.example"
	preset, _ := LookupPreset(PresetBalanced)
	minCount, maxCount := preset.Counts(RoleDMInbox)
	var before SelectResult
	for _, paid := range []bool{false, true} {
		premiumInput.PaidAccess = paid
		target := ScoreRelay(premiumInput)
		target.URL, target.Current = premium, true
		if !target.Eligible {
			t.Fatalf("paid_access=%v made the relay ineligible: %s", paid, target.IneligibleReason)
		}
		candidates := []ScoredRelay{target}
		for i, url := range []string{"wss://a.example", "wss://b.example", "wss://c.example"} {
			candidate := scored(url, .49+float64(i)/100, url, nil)
			candidate.Current = true
			candidates = append(candidates, candidate)
		}
		got := Select(SelectRequest{Role: RoleDMInbox, Objective: ObjectiveQuality, Min: minCount, Max: maxCount,
			RetainExisting: preset.RetainExisting, Hysteresis: preset.Hysteresis, QualityBias: preset.QualityBias,
			DiversityFactor: preset.DiversityFactor, Relays: candidates})
		if got.removals[premium].code != "trimmed_to_cap" || containsURL(got, premium) {
			t.Fatalf("paid_access=%v did not reproduce independent size trimming: %+v", paid, got)
		}
		if paid && !reflect.DeepEqual(before, got) {
			t.Fatalf("paid_access alone changed selection: before %+v after %+v", before, got)
		}
		before = got
	}
}

func TestSwapKeepsAnAlreadySelectedPreferredRelay(t *testing.T) {
	preferred := scored("wss://preferred.example", .15, "preferred", nil)
	preferred.Preferred = true
	better := scored("wss://higher-score.example", .9, "higher-score", nil)
	req := SelectRequest{Role: RoleSearch, Objective: ObjectiveQuality, Min: 1, Max: 1,
		Hysteresis: .08, Relays: []ScoredRelay{better, preferred}}
	result := Select(req)
	if !result.ConstraintsSatisfied || !containsURL(result, preferred.URL) {
		t.Fatalf("a later swap quietly displaced a satisfied preference: %+v", result)
	}
}

func TestTiedSelectionIsIndependentOfInputOrder(t *testing.T) {
	first := scored("wss://a.example", .5, "a", map[string]float64{"a": .2, "b": .1})
	second := scored("wss://b.example", .5, "b", map[string]float64{"c": .3})
	members := []CohortMember{{Pubkey: "a", Weight: .2, HasDeclaration: true},
		{Pubkey: "b", Weight: .1, HasDeclaration: true}, {Pubkey: "c", Weight: .3, HasDeclaration: true}}
	req := SelectRequest{Role: RoleSearch, Objective: ObjectiveQuality, Min: 1, Max: 1,
		QualityBias: .15, Hysteresis: .08, Members: members, Relays: []ScoredRelay{first, second}}
	want := Select(req)
	req.Relays = []ScoredRelay{second, first}
	req.Members = []CohortMember{members[2], members[1], members[0]}
	if got := Select(req); !reflect.DeepEqual(want, got) || !containsURL(got, first.URL) {
		t.Fatalf("tie depended on input order: forward %+v reverse %+v", want, got)
	}
}

func TestUnverifiedDMCanWinSwapOnDeclarationOverlap(t *testing.T) {
	preset, _ := LookupPreset(PresetBalanced)
	minCount, maxCount := preset.Counts(RoleDMInbox)
	first := scored("wss://a.example", .499, "a", nil)
	second := scored("wss://b.example", .499, "b", nil)
	third := scored("wss://c.example", .499, "c", nil)
	first.Current, second.Current, third.Current = true, true, true
	alternative := scored("wss://d.example", .500, "d", map[string]float64{"declares": .2})
	req := SelectRequest{Role: RoleDMInbox, Objective: ObjectiveQuality, Min: minCount, Max: maxCount,
		RetainExisting: true, Hysteresis: preset.Hysteresis, QualityBias: preset.QualityBias,
		DiversityFactor: preset.DiversityFactor, Members: []CohortMember{
			{Pubkey: "declares", Weight: .2, HasDeclaration: true},
			{Pubkey: "other", Weight: .8, HasDeclaration: true},
		}, Relays: []ScoredRelay{first, second, third, alternative}}
	result := Select(req)
	decision := result.removals[first.URL]
	if decision.code != "set_swap" || decision.partner != alternative.URL || decision.delta <= decision.threshold {
		t.Fatalf("weak role evidence changed the documented set calculation: %+v", result)
	}
}

func TestSearchFunctionalityConfidenceReflectsRecentFailures(t *testing.T) {
	now := time.Date(2026, 12, 3, 14, 11, 0, 0, time.UTC)
	in := ScoreInput{Role: RoleSearch, CohortKnown: true, Evidence: Evidence{Now: now,
		Observations: []Observation{{Capability: CapSearch, Status: StatusVerified, Source: "probe",
			Confidence: .8, ObservedAt: now, SampleCount: 4, RecentWindow: 4}},
	}}
	verified := ScoreRelay(in)
	in.Evidence.Observations[0].RecentFailures = 2
	degraded := ScoreRelay(in)
	if !degraded.Eligible || degraded.Confidence >= verified.Confidence ||
		degraded.Score == nil || verified.Score == nil || *degraded.Score >= *verified.Score {
		t.Fatalf("recent failures did not lower the score and confidence: before %+v after %+v", verified, degraded)
	}
}

func TestCoverageRegressionKeepsItsNegativeMagnitude(t *testing.T) {
	current, proposed := .663, .653
	if got := round3(proposed - current); got != -.010 {
		t.Fatalf("coverage decline rounded to %v, want -.010", got)
	}
}
