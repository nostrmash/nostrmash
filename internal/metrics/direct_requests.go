package metrics

import "github.com/prometheus/client_golang/prometheus"

var (
	directReceived = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_direct_http_started_total", Help: "Native primary GET shapes entering request logging before admission.",
	}, []string{"surface"})
	directInFlight = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nostrmash_direct_http_in_flight", Help: "Native primary GET requests still inside the HTTP boundary.",
	}, []string{"surface"})
	directFinished = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_direct_http_finished_total", Help: "One terminal outcome per native primary GET shape, including early exits.",
	}, []string{"surface", "result"})
)

func registerDirectRequests() { registry.MustRegister(directReceived, directInFlight, directFinished) }

// DirectRequests caches the finite label set once at API startup. Other
// binaries should not expose zero-valued series for an absent handler.
type DirectRequests struct {
	started  prometheus.Counter
	active   prometheus.Gauge
	finished map[string]prometheus.Counter
}

func NativeRequests() map[string]*DirectRequests {
	ensureRegistered()
	result := map[string]*DirectRequests{}
	for _, surface := range []string{"event_by_id", "profile_by_pubkey", "note_summary", "profile_summary"} {
		series := &DirectRequests{
			started:  directReceived.WithLabelValues(surface),
			active:   directInFlight.WithLabelValues(surface),
			finished: make(map[string]prometheus.Counter),
		}
		for _, reason := range []string{"panic", "write_failure", "deadline", "canceled", "db_acquire", "rate_limit", "explicit_unavailable", "compatibility_unavailable", "server_error", "not_found", "other_429", "other_4xx", "redirect", "success", "unknown"} {
			series.finished[reason] = directFinished.WithLabelValues(surface, reason)
		}
		result[surface] = series
	}
	return result
}

func (d *DirectRequests) Begin() {
	d.started.Inc()
	d.active.Inc()
}

func (d *DirectRequests) End(result string) {
	c := d.finished[result]
	if c == nil {
		c = d.finished["unknown"]
	}
	c.Inc()
	d.active.Dec()
}
