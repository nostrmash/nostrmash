package config

import (
	"fmt"
	"os"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
)

// LoadLifecyclePolicy resolves the role-owned manifest and verifies an
// optional common deployment pin before a role opens any writer.
func LoadLifecyclePolicy() (lifecycle.Effective, error) {
	policy, err := ResolveLifecyclePolicy([]byte(os.Getenv("NOSTRMASH_LIFECYCLE_POLICY")))
	if err != nil {
		return lifecycle.Effective{}, fmt.Errorf("NOSTRMASH_LIFECYCLE_POLICY: %w", err)
	}
	if expected := os.Getenv("NOSTRMASH_LIFECYCLE_EXPECTED_DIGEST"); expected != "" &&
		(policy.Application != "preview" || expected != policy.Digest) {
		return lifecycle.Effective{}, fmt.Errorf("NOSTRMASH_LIFECYCLE_EXPECTED_DIGEST disagrees with the resolved preview")
	}
	return policy, nil
}

// ResolveLifecyclePolicy shares the same canonical and census kind inventory
// as the deployed subscriptions.
func ResolveLifecyclePolicy(raw []byte) (lifecycle.Effective, error) {
	return lifecycle.Load(raw, lifecycle.Catalog{
		CanonicalKinds: defaultFilterGroupKinds,
		CensusKinds:    CensusKinds(),
	})
}
