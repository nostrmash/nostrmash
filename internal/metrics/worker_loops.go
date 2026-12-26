package metrics

import "github.com/prometheus/client_golang/prometheus"

var workerBackgroundLoopErrorsTotal *prometheus.CounterVec

func registerWorkerLoopMetrics() {
	workerBackgroundLoopErrorsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_worker_background_loop_errors_total",
			Help: "Errors from worker background loops that do not pass through the job queue.",
		},
		[]string{"loop"},
	)
	workerBackgroundLoopErrorsTotal.WithLabelValues("nip05_verification")
	registry.MustRegister(workerBackgroundLoopErrorsTotal)
}

// IncWorkerBackgroundLoopError counts one failed iteration of a named loop.
// loop is a fixed label, not a pubkey or query.
func IncWorkerBackgroundLoopError(loop string) {
	ensureRegistered()
	if loop == "" {
		loop = "unknown"
	}
	workerBackgroundLoopErrorsTotal.WithLabelValues(loop).Inc()
}
