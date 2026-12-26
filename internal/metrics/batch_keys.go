package metrics

import "github.com/prometheus/client_golang/prometheus"

var lookupBatchKeys = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "nostrmash_lookup_batch_keys_total",
	Help: "Normalized unique keys entering one batch and their returned dispositions. Exclude started when summing terminal outcomes.",
}, []string{"entity", "origin", "result"})

// AddLookupBatchKeys accepts only internal entity, origin and outcome constants.
// Add once per populated result, independently of the size and retry count.
func AddLookupBatchKeys(entity, origin, result string, count int) {
	if count <= 0 {
		return
	}
	ensureRegistered()
	lookupBatchKeys.WithLabelValues(entity, origin, result).Add(float64(count))
}
