package metrics

import "github.com/prometheus/client_golang/prometheus"

var (
	durability = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_recovery_cohort_total",
		Help: "Sampled 48-hour guarded recovery enrollments and terminal dispositions by workload and elapsed age.",
	}, []string{"workload", "result", "age"})
	durabilityOpen = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nostrmash_recovery_cohort_open",
		Help: "Outstanding process-local samples. A process reset censors these observations.",
	}, []string{"workload"})
	durabilityBytes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_recovery_cohort_payload_bytes_total",
		Help: "Signed JSON payload bytes enrolled, excluding database indexes, WAL and projection cost.",
	}, []string{"workload"})
)

// RecordRecoverySample takes internal workload and disposition constants only.
func RecordRecoverySample(workload, result, age string, size int) {
	ensureRegistered()
	durability.WithLabelValues(workload, result, age).Inc()
	if result == "enrolled" {
		durabilityOpen.WithLabelValues(workload).Inc()
		durabilityBytes.WithLabelValues(workload).Add(float64(size))
	} else {
		durabilityOpen.WithLabelValues(workload).Dec()
	}
}
