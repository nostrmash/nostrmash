package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var lookupAdmissionOutcomes *prometheus.CounterVec
var lookupAdmissionPhase *prometheus.HistogramVec

func registerLookupAdmissionMetrics() {
	lookupAdmissionOutcomes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_lookup_admission_outcomes_total",
		Help: "Guarded lookup admission outcomes at each boundary, attributed to a bounded workload class.",
	}, []string{"workload", "stage", "result"})
	lookupAdmissionPhase = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "nostrmash_lookup_admission_phase_seconds",
		Help:    "Guarded lookup admission wait and execution times by workload and phase, including interrupted waits.",
		Buckets: []float64{.001, .005, .01, .025, .05, .1, .2, .5, 1, 2, 3},
	}, []string{"workload", "phase"})
	registry.MustRegister(lookupAdmissionOutcomes, lookupAdmissionPhase)
}

func IncLookupAdmission(workload, stage, result string) {
	ensureRegistered()
	lookupAdmissionOutcomes.WithLabelValues(workload, stage, result).Inc()
}

func ObserveLookupAdmission(workload, phase string, elapsed time.Duration) {
	ensureRegistered()
	lookupAdmissionPhase.WithLabelValues(workload, phase).Observe(elapsed.Seconds())
}
