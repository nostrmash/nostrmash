package lifecycle

import (
	"fmt"
	"slices"
)

const (
	Identity     Feature = "identity"
	Graph        Feature = "graph_and_trust"
	Threads      Feature = "conversations"
	Engagement   Feature = "engagement"
	Analytics    Feature = "creator_analytics"
	SearchBrowse Feature = "search_and_discovery"
	Relays       Feature = "relay_intelligence"
	Media        Feature = "long_form_and_media"
	Communities  Feature = "communities"
	Live         Feature = "live_activities"
	PollsGoals   Feature = "polls_and_goals"
	Messaging    Feature = "messaging"
	Statistics   Feature = "network_statistics"
	Primal       Feature = "primal_compatibility"
)

type bundle struct {
	feature Feature
	needs   []Feature
	signed  []int
	current []int
}

// The signed requirements are the required retained inputs. Other available
// kinds may enrich a surface. Bundle selection does not remove any acquisition.
var bundles = []bundle{
	{Identity, nil, nil, []int{0}},
	{Graph, []Feature{Identity}, nil, []int{3}},
	{Threads, []Feature{Identity}, []int{1, 1111}, nil},
	{Engagement, []Feature{Threads}, []int{6, 7, 16, 9735}, nil},
	{Analytics, []Feature{Graph, Threads, Engagement, Media}, []int{1, 30023}, []int{10002}},
	{SearchBrowse, []Feature{Threads}, []int{1}, []int{0}},
	{Relays, []Feature{Identity}, nil, []int{3, 10002}},
	{Media, []Feature{Identity}, []int{20, 21, 22, 1063, 30023, 34235, 34236}, nil},
	{Communities, []Feature{Identity}, []int{9, 11, 39000, 39001, 39002, 39003}, nil},
	{Live, []Feature{Identity}, []int{1311, 30311}, nil},
	{PollsGoals, []Feature{Identity}, []int{1018, 1068, 9041, 9735}, nil},
	{Messaging, []Feature{Identity}, []int{4, 1059, 10050, 10051}, nil},
	{Statistics, nil, nil, nil},
	{Primal, []Feature{Threads, Graph, Engagement, Messaging, Live, Media, PollsGoals}, []int{9802, 10001, 10003, 30000}, []int{10002}},
}

func resolveFeatures(m Manifest, catalog Catalog) (map[Feature]bool, map[int]AcquisitionMode, error) {
	features := make(map[Feature]bool, len(bundles))
	for _, b := range bundles {
		features[b.feature] = true
	}
	for feature, on := range m.Features {
		if _, known := features[feature]; !known {
			return nil, nil, fmt.Errorf("unknown feature %q", feature)
		}
		if feature == Identity && !on {
			return nil, nil, fmt.Errorf("authoritative identity is mandatory")
		}
		features[feature] = on
	}
	modes, err := resolveModes(m, catalog)
	if err != nil {
		return nil, nil, err
	}
	for _, b := range bundles {
		if !features[b.feature] {
			continue
		}
		for _, dep := range b.needs {
			if !features[dep] {
				return nil, nil, fmt.Errorf("feature %q requires feature %q", b.feature, dep)
			}
		}
		for _, kind := range b.signed {
			if modes[kind] != Full {
				return nil, nil, fmt.Errorf("feature %q requires full acquisition of kind %d", b.feature, kind)
			}
		}
		for _, kind := range b.current {
			if modes[kind] != Full && modes[kind] != CurrentState {
				return nil, nil, fmt.Errorf("feature %q requires authoritative kind %d", b.feature, kind)
			}
		}
	}
	return features, modes, nil
}

func resolveModes(m Manifest, catalog Catalog) (map[int]AcquisitionMode, error) {
	modes := make(map[int]AcquisitionMode, len(catalog.CanonicalKinds)+len(catalog.CensusKinds))
	for _, kind := range catalog.CanonicalKinds {
		modes[kind] = Full
	}
	for _, kind := range catalog.CensusKinds {
		if _, exists := modes[kind]; exists {
			return nil, fmt.Errorf("kind %d has overlapping full and census ownership", kind)
		}
		modes[kind] = Census
	}
	for kind, desired := range m.Acquisition {
		prior, known := modes[kind]
		if !known {
			return nil, fmt.Errorf("unknown acquisition kind %d", kind)
		}
		valid := false
		switch desired {
		case Full:
			valid = prior == Full
		case CurrentState:
			valid = prior == Full && slices.Contains([]int{0, 3, 10002}, kind)
		case Census:
			valid = prior == Census
		case OnDemand:
			// Only the audited, signed exact-ID/profile lookup lanes have
			// bounded receipt binding, visibility and deletion safeguards.
			valid = prior == Full && (kind == 0 || kind == 1)
		case Disabled:
			valid = true
		}
		if !valid {
			return nil, fmt.Errorf("kind %d does not support acquisition mode %q", kind, desired)
		}
		modes[kind] = desired
	}
	for _, kind := range []int{5, 1984, 1985, 10000} {
		if modes[kind] != Full {
			return nil, fmt.Errorf("kind %d is required for retained-content integrity", kind)
		}
	}
	return modes, nil
}

// PublicFeatures reports the running baseline. Preview requests and
// capacity limits are private deployment configuration.
func PublicFeatures(primalV1Enabled bool) map[Feature]FeatureStatus {
	out := make(map[Feature]FeatureStatus, len(bundles))
	for _, b := range bundles {
		out[b.feature] = FeatureStatus{Support: "supported", Coverage: "unknown"}
	}
	out[Primal] = FeatureStatus{Support: "supported", Coverage: "unknown", VersionedSocket: &primalV1Enabled}
	return out
}

type FeatureStatus struct {
	Support         string `json:"support"`
	Coverage        string `json:"coverage"`
	VersionedSocket *bool  `json:"v1_socket,omitempty"`
}
