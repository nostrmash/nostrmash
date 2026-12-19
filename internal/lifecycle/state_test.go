package lifecycle_test

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
)

func resolveStateFixture(t *testing.T, version, generation int, preset, overrides string) lifecycle.Effective {
	t.Helper()
	manifest := fmt.Sprintf(`{"version":%d,"generation":%d,"preset":%q,"capacity":{"postgres_bytes":12000000000,"search_bytes":5000000000,"free_reserve_bytes":1000000000}%s}`,
		version, generation, preset, overrides)
	p, err := config.ResolveLifecyclePolicy([]byte(manifest))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCurrentStateVersionAndPresets(t *testing.T) {
	v1 := resolveStateFixture(t, 1, 1, "balanced", "")
	encoded, err := json.Marshal(v1)
	if err != nil || strings.Contains(string(encoded), `"state":`) {
		t.Fatalf("v1 acquired new bytes: %s (%v)", encoded, err)
	}
	for _, test := range []struct {
		preset             string
		ordinary, inactive int
	}{{"compact", 30, 180}, {"balanced", 90, 365}, {"archive", 0, 0}} {
		t.Run(test.preset, func(t *testing.T) {
			p := resolveStateFixture(t, 2, 2, test.preset, "")
			for _, caseOf := range []struct {
				h    lifecycle.Horizon
				want int
			}{{p.Retention[lifecycle.Canonical], test.ordinary}, {p.State.Profile.Inactivity, test.inactive}, {p.State.Graph.Inactivity, test.inactive}} {
				if caseOf.want == 0 {
					if caseOf.h.Mode != lifecycle.Unlimited || caseOf.h.Days != nil {
						t.Fatalf("expected unlimited, got %+v", caseOf.h)
					}
				} else if caseOf.h.Mode != lifecycle.Finite || caseOf.h.Days == nil || *caseOf.h.Days != caseOf.want {
					t.Fatalf("expected %d finite days, got %+v", caseOf.want, caseOf.h)
				}
			}
			if p.Retention[lifecycle.Winners].Mode != lifecycle.NotApplicable || p.Application != "preview" {
				t.Fatal("state trial altered signed authority")
			}
			transition, err := lifecycle.Compare(v1, p)
			if err != nil || !transition.StateReview || !transition.CoverageUnknown || transition.AllowExpiry || transition.HistoricalBackfill {
				t.Fatalf("unexpected transition %+v: %v", transition, err)
			}
			if _, err := p.VerifiedCopy(); err != nil {
				t.Fatal(err)
			}
			if test.preset == "archive" && p.Retention[lifecycle.Superseded].Mode != lifecycle.Unlimited {
				t.Fatal("version 2 Archive must explicitly retain eligible superseded proof")
			}
			if test.preset == "archive" && p.State.Graph.Quiet.Mode != lifecycle.NotApplicable {
				t.Fatal("Archive should report quiet dematerialisation as inapplicable")
			}
		})
	}
}

func TestCurrentStatePartialOverridePreservesOtherPresetChoices(t *testing.T) {
	p := resolveStateFixture(t, 2, 3, "balanced", `,"state":{"profile":{"inactivity":{"mode":"finite","days":180}},"graph":{"quiet":{"mode":"inherit"}}}`)
	if *p.State.Profile.Inactivity.Days != 180 || *p.State.Profile.Quiet.Days != 90 ||
		p.State.Profile.Dormant != lifecycle.ReducedDormant || p.State.Profile.AcquireScope != lifecycle.BroadScope ||
		*p.State.Graph.Inactivity.Days != 365 || p.State.Graph.Quiet.Mode != lifecycle.Inherited {
		t.Fatalf("independent state overrides changed other decisions: %+v", p.State)
	}
}

func TestStateValidationAndIndependentScopes(t *testing.T) {
	const cfg = `{"version":%d,"generation":3,"preset":%q,"capacity":{"postgres_bytes":12000000000,"search_bytes":5000000000,"free_reserve_bytes":1000000000}%s}`
	const optionalGraph = `"graph":{"inactivity":{"mode":"finite","days":730},"quiet":{"mode":"finite","days":90},"dormant":"signed_only","acquire_scope":"budgeted_subset","projection_scope":"broad"}`
	const budget = `"optional_budget":{"graph_bytes":1000}`
	for _, test := range []struct {
		version                     int
		preset, overrides, contains string
	}{
		{1, "balanced", `,"state":{}`, "version 2"},
		{2, "balanced", `,"state":{"optional_budget":{"profile_bytes":9223372036854775807,"graph_bytes":1}}`, "PostgreSQL ceiling"},
		{2, "balanced", `,"features":{"primal_compatibility":false},"state":{` + optionalGraph + `,"optional_budget":{"profile_bytes":1000}}`, "explicit optional byte budget"},
		{2, "balanced", `,"state":{` + optionalGraph + `,` + budget + `}`, "Primal compatibility"},
		{2, "archive", `,"acquisition":{"3":"current_state"}`, "superseded retention"},
	} {
		_, err := config.ResolveLifecyclePolicy([]byte(fmt.Sprintf(cfg, test.version, test.preset, test.overrides)))
		if err == nil || !strings.Contains(err.Error(), test.contains) {
			t.Fatalf("want %q, got %v", test.contains, err)
		}
	}
	p := resolveStateFixture(t, 2, 3, "balanced", `,"retention":{"canonical_background":{"mode":"finite","days":180}},"features":{"primal_compatibility":false},"state":{`+optionalGraph+`,`+budget+`}`)
	if *p.Retention[lifecycle.Canonical].Days != 180 || *p.State.Profile.Inactivity.Days != 365 || *p.State.Graph.Inactivity.Days != 730 {
		t.Fatal("profile, graph and canonical history overrides are not independent")
	}
	capacity := lifecycle.OptionalCapacity{Generation: p.Generation, PolicyDigest: p.Digest, Permitting: true,
		Allocated: 900, Outstanding: 50, DurableMargin: 100, HostMargin: 100, RecoveryMargin: 45}
	if got := p.PreviewOptionalState(lifecycle.OptionalGraph, 46, capacity); got.Status != "unfunded" || got.UnmetBytes != 1 {
		t.Fatalf("recovery should bind first: %+v", got)
	}
	if got := p.PreviewOptionalState(lifecycle.OptionalGraph, 45, capacity); got.Status != "fits_preview" {
		t.Fatalf("boundary should fit: %+v", got)
	}
	capacity.HostMargin = 0
	if got := p.PreviewOptionalState(lifecycle.OptionalGraph, 1, capacity); got.Status != "unfunded" || got.UnmetBytes != 1 {
		t.Fatalf("outstanding work and reserve can consume host headroom: %+v", got)
	}
	capacity.HostMargin = 100
	capacity.Allocated = math.MaxInt64
	if got := p.PreviewOptionalState(lifecycle.OptionalGraph, 1, capacity); got.UnmetBytes != 1 {
		t.Fatalf("overflow can never make a budget fit: %+v", got)
	}
	capacity.PolicyDigest = "stale"
	if got := p.PreviewOptionalState(lifecycle.OptionalGraph, 1, capacity); got.Status != "held" {
		t.Fatalf("stale budget cut was accepted: %+v", got)
	}
}

func TestActivityClockAndCoverageBoundaries(t *testing.T) {
	p := resolveStateFixture(t, 2, 3, "compact", "")
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	const day = 24 * time.Hour
	base := lifecycle.StateReceipt{Kind: 1, Path: lifecycle.Background, FirstCommit: true, Public: true,
		LiveObservation: true, AuthoredAt: now.Add(time.Second), AcceptedAt: now}
	got, ok := p.State.ClassifyActivity(base)
	if !ok || !got.At.Equal(now) || !reflect.DeepEqual(got.Obligations, []lifecycle.StateObligation{lifecycle.AuthorRelevance, lifecycle.ProfileRelevance}) {
		t.Fatalf("unexpected future clamping or unrelated effect: %+v", got)
	}
	for label, change := range map[string]func(*lifecycle.StateReceipt){
		"duplicate":          func(r *lifecycle.StateReceipt) { r.FirstCommit = false },
		"delayed":            func(r *lifecycle.StateReceipt) { r.AuthoredAt = now.Add(-2*day - time.Second) },
		"future":             func(r *lifecycle.StateReceipt) { r.AuthoredAt = now.Add(61 * time.Second) },
		"lookup":             func(r *lifecycle.StateReceipt) { r.Path = lifecycle.ProfileLookup },
		"repair":             func(r *lifecycle.StateReceipt) { r.LiveObservation = false },
		"private":            func(r *lifecycle.StateReceipt) { r.Public = false },
		"unchanged metadata": func(r *lifecycle.StateReceipt) { r.Kind, r.Change = 0, lifecycle.Unchanged },
	} {
		r := base
		change(&r)
		if _, ok := p.State.ClassifyActivity(r); ok {
			t.Fatalf("%s renewed activity", label)
		}
	}
	base.Kind, base.Change = 10002, lifecycle.MeaningfullyChanged
	got, ok = p.State.ClassifyActivity(base)
	if !ok || !reflect.DeepEqual(got.Obligations, []lifecycle.StateObligation{lifecycle.RouteRelevance}) {
		t.Fatalf("routing change renewed unrelated state: %+v", got)
	}
	coverage := lifecycle.StateCoverage{Generation: p.Generation, PolicyDigest: p.Digest, ContinuousFrom: now.Add(-180 * day),
		Watermark: now, LastMeaningful: now.Add(-180 * day), ResidentFrom: now.Add(-7 * day), Reconciled: true}
	if got := p.AssessState(lifecycle.GraphRelevance, now, coverage); got != lifecycle.StateEligible {
		t.Fatalf("exact threshold should be eligible, got %s", got)
	}
	coverage.ContinuousFrom = coverage.ContinuousFrom.Add(time.Second)
	if got := p.AssessState(lifecycle.GraphRelevance, now, coverage); got == lifecycle.StateEligible {
		t.Fatal("activity before a gap completed the required horizon")
	}
	coverage.LastMeaningful = time.Time{}
	if got := p.AssessState(lifecycle.GraphRelevance, now, coverage); got != lifecycle.StateUnknown {
		t.Fatalf("missing activity is not a negative fact: %s", got)
	}
	coveredProfile := coverage
	coveredProfile.Protected = true
	if p.AssessState(lifecycle.ProfileRelevance, now, coveredProfile) != lifecycle.StateProtected ||
		p.AssessState(lifecycle.GraphRelevance, now, coverage) == lifecycle.StateProtected {
		t.Fatal("protection crossed obligation boundary")
	}
}
