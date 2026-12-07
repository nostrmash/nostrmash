package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var apiPartialResponsesTotal *prometheus.CounterVec

var profileSearchPhase = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "nostrmash_profile_search_phase_seconds",
	Help:    "Time spent in each phase of the profile-search endpoint, by page type.",
	Buckets: prometheus.DefBuckets,
}, []string{"phase", "page"})

func ObserveProfileSearchPhase(phase, page string, start time.Time) {
	ensureRegistered()
	profileSearchPhase.WithLabelValues(phase, page).Observe(time.Since(start).Seconds())
}

func registerAPIMetrics() {
	apiPartialResponsesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_api_partial_response_total",
			Help: "API responses degraded to partial results because an enrichment dependency failed, by surface and component.",
		},
		[]string{"surface", "component"},
	)
	registry.MustRegister(apiPartialResponsesTotal, profileSearchPhase)
}

// IncAPIPartialResponse records that a response surface returned partial data
// because the named enrichment component failed for a non-not-found reason.
func IncAPIPartialResponse(surface, component string) {
	ensureRegistered()
	apiPartialResponsesTotal.WithLabelValues(surface, component).Inc()
}
