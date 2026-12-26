package metrics

import "github.com/prometheus/client_golang/prometheus"

var relayWaiterResults = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "nostrmash_lookup_relay_waiters_total",
	Help: "Outcomes observed by direct single-key callers at shared lookup or direct bypass. Excludes disabled fallback and requests canceled before entry.",
}, []string{"entity", "role", "result"})

func RecordRelayWaiter(entity, role, result string) {
	ensureRegistered()
	relayWaiterResults.WithLabelValues(entity, role, result).Inc()
}
