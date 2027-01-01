package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	lookupSlotWaitOverlap = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_lookup_fallback_direct_wait_overlap_total",
		Help: "Direct slot waits by optional execution observed throughout (held), across a transition (changed), or absent between observations (none).",
	}, []string{"entity", "result", "optional"})
	lookupSlotSeconds = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_lookup_fallback_slot_seconds_total",
		Help: "Occupied shared lookup slot seconds charged at release. Excludes waiting for a slot.",
	}, []string{"entity", "lane"})
	lookupSlotReleases = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_lookup_fallback_slot_releases_total",
		Help: "Released shared lookup slots. One per admitted execution, independent of fanout or follower count.",
	}, []string{"entity", "lane"})
	profilePreBatchRefusals = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_lookup_profile_batch_refusals_total",
		Help: "Profile batches rejected by the pending batch bound before slot admission. Subset of existing rejections.",
	}, []string{"lane"})
)

func RecordLookupSlotRelease(entity, lane string, elapsed time.Duration) {
	ensureRegistered()
	lookupSlotSeconds.WithLabelValues(entity, lane).Add(max(0, elapsed.Seconds()))
	lookupSlotReleases.WithLabelValues(entity, lane).Inc()
}

func RecordProfileBatchRefusal(lane string) {
	ensureRegistered()
	profilePreBatchRefusals.WithLabelValues(lane).Inc()
}
