package config

import "github.com/nostrmash/nostrmash/internal/lifecycle"

// ResolveLifecyclePolicy shares the same canonical and census kind inventory
// as the deployed subscriptions.
func ResolveLifecyclePolicy(raw []byte) (lifecycle.Effective, error) {
	return lifecycle.Load(raw, lifecycle.Catalog{
		CanonicalKinds: defaultFilterGroupKinds,
		CensusKinds:    CensusKinds(),
	})
}
