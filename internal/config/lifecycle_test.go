package config

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
)

func manifest(preset string, generation int, extra string) []byte {
	return []byte(fmt.Sprintf(`{"version":1,"generation":%d,"preset":%q,"capacity":{"postgres_bytes":12000,"search_bytes":5000,"free_reserve_bytes":1000}%s}`,
		generation, preset, extra))
}

func TestLifecyclePreservesLegacyAndIndependentPresetClocks(t *testing.T) {
	legacy, err := ResolveLifecyclePolicy(nil)
	if err != nil {
		t.Fatal(err)
	}
	if legacy.Application != "legacy" || !slices.Equal(legacy.PrimaryKinds(), defaultFilterGroupKinds) ||
		!slices.Equal(legacy.CensusKinds(), CensusKinds()) {
		t.Fatalf("legacy changed: %+v", legacy)
	}
	for _, tc := range []struct {
		preset string
		mode   lifecycle.DurationMode
		days   int
	}{
		{"compact", lifecycle.Finite, 30},
		{"balanced", lifecycle.Finite, 90},
		{"archive", lifecycle.Unlimited, 0},
	} {
		p, err := ResolveLifecyclePolicy(manifest(tc.preset, 1, ""))
		if err != nil {
			t.Fatal(err)
		}
		canonical := p.Retention[lifecycle.Canonical]
		if canonical.Mode != tc.mode || canonical.Days != nil && *canonical.Days != tc.days ||
			*p.Retention[lifecycle.Creator].Days != 120 || *p.Retention[lifecycle.Search].Days != 14 ||
			*p.Retention[lifecycle.Interaction].Days != 30 || p.Application != "preview" {
			t.Fatalf("unexpected %s retention %+v", tc.preset, p.Retention)
		}
	}
	custom, err := ResolveLifecyclePolicy(manifest("compact", 1,
		`,"retention":{"canonical_background":{"mode":"finite","days":180},"superseded_versions":{"mode":"unlimited"},"search":{"mode":"inherit"}}`))
	if err != nil || *custom.Retention[lifecycle.Canonical].Days != 180 ||
		custom.Retention[lifecycle.Superseded].Mode != lifecycle.Unlimited ||
		custom.Retention[lifecycle.Search].Mode != lifecycle.Inherited {
		t.Fatalf("custom %+v, %v", custom, err)
	}
}

func TestLifecycleOverrideAndPathValidation(t *testing.T) {
	p, err := ResolveLifecyclePolicy(manifest("balanced", 3,
		`,"features":{"primal_compatibility":false,"live_activities":false},"acquisition":{"0":"current_state","1311":"disabled","1222":"disabled"}`))
	if err != nil {
		t.Fatal(err)
	}
	if p.AcquisitionIntent(lifecycle.Background, 0) != lifecycle.CurrentCandidate ||
		p.AcquisitionIntent(lifecycle.Background, 1311) != lifecycle.OutsideScope ||
		p.AcquisitionIntent(lifecycle.Background, 1244) != lifecycle.CensusOnly ||
		p.AcquisitionIntent(lifecycle.Publication, 1311) != lifecycle.SeparateAuthority ||
		p.AcquisitionIntent(lifecycle.Backfill, 1) != lifecycle.SeparateAuthority {
		t.Fatal("wrong resolved path intent")
	}
	cache, err := ResolveLifecyclePolicy(manifest("compact", 4,
		`,"features":{"search_and_discovery":false,"primal_compatibility":false,"engagement":false,"conversations":false,"creator_analytics":false},"acquisition":{"1":"on_demand"}`))
	if err != nil || cache.AcquisitionIntent(lifecycle.EventLookup, 1) != lifecycle.LookupOnly ||
		cache.AcquisitionIntent(lifecycle.Background, 1) != lifecycle.OutsideScope {
		t.Fatalf("lookup policy %+v, %v", cache, err)
	}
	for _, rejected := range []string{
		`,"features":{"graph_and_trust":false}`,
		`,"features":{"identity":false}`,
		`,"acquisition":{"5":"disabled"}`,
		`,"acquisition":{"1":"census"}`,
		`,"acquisition":{"1222":"full"}`,
		`,"acquisition":{"1":"current_state"}`,
		`,"acquisition":{"1":"on_demand"}`,
		`,"acquisition":{"20030":"full"}`,
		`,"acquisition":{"00":"full","0":"current_state"}`,
		`,"retention":{"creator_evidence":{"mode":"finite","days":90}}`,
		`,"retention":{"search":{"mode":"unlimited"}}`,
		`,"retention":{"canonical_background":{"mode":"finite","days":0}}`,
		`,"retention":{"canonical_background":{"mode":"unlimited","days":1}}`,
		`,"retention":{"canonical_background":{"mode":"inapplicable"}}`,
		`,"retention":{"canonical_background":{"mode":"finite","days":null}}`,
		`,"retention":null`,
		`,"apply":true`,
		`,"Generation":13`,
		`,"generation":13`,
	} {
		if _, err := ResolveLifecyclePolicy(manifest("balanced", 7, rejected)); err == nil {
			t.Errorf("accepted incompatible policy %s", rejected)
		}
	}
	noBudget := strings.Replace(string(manifest("archive", 7, "")), "12000", "0", 1)
	if _, err := ResolveLifecyclePolicy([]byte(noBudget)); err == nil {
		t.Fatal("accepted archive without budget")
	}
}

func TestLifecyclePolicySharedStartupAndTransition(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost:1/test")
	compact, _ := ResolveLifecyclePolicy(manifest("compact", 1, ""))
	archive, _ := ResolveLifecyclePolicy(manifest("archive", 2, ""))
	balanced, _ := ResolveLifecyclePolicy(manifest("balanced", 3, ""))
	t.Setenv("NOSTRMASH_LIFECYCLE_POLICY", string(manifest("balanced", 3, "")))
	t.Setenv("NOSTRMASH_LIFECYCLE_EXPECTED_DIGEST", balanced.Digest)
	for _, role := range []string{"api", "ingestor", "worker", "trust_worker"} {
		s, err := loadSharedConfig(role)
		if err != nil || s.Lifecycle.Digest != balanced.Digest {
			t.Fatalf("role %s does not resolve the shared generation: %v", role, err)
		}
	}
	extension, err := lifecycle.Compare(compact, archive)
	if err != nil || len(extension.ReviewAge) != 0 || !extension.CoverageUnknown || extension.HistoricalBackfill {
		t.Fatalf("unsafe extension: %+v %v", extension, err)
	}
	short, err := lifecycle.Compare(archive, balanced)
	if err != nil || !slices.Contains(short.ReviewAge, lifecycle.Canonical) || short.AllowExpiry {
		t.Fatalf("unsafe shortening: %+v %v", short, err)
	}
	if _, err := lifecycle.Compare(balanced, compact); err == nil {
		t.Fatal("accepted a rollback that would reuse an old writer generation")
	}
	t.Setenv("NOSTRMASH_LIFECYCLE_POLICY", string(manifest("archive", 2, "")))
	for _, role := range []string{"api", "ingestor", "worker", "trust_worker"} {
		if _, err := loadSharedConfig(role); err == nil {
			t.Fatalf("role %s accepted a manifest that disagrees with the deployment pin", role)
		}
	}
	t.Setenv("NOSTRMASH_LIFECYCLE_POLICY", "")
	if _, err := LoadLifecyclePolicy(); err == nil {
		t.Fatal("accepted a missing manifest with a deployment pin")
	}
}
