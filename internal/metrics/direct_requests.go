package metrics

import (
	"slices"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	threadFailureCauses = []string{
		"busy", "incomplete", "timeout", "canceled", "other",
		"writer_caller_busy", "writer_rate_limited", "writer_timeout", "writer_follow_up", "writer_other",
	}
	threadFailures = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_native_thread_focus_failures_total",
		Help: "Temporary native thread focus failures after the second local miss, before HTTP response handling.",
	}, []string{"cause"})
	directReuse = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_direct_http_reuse_total", Help: "Primary note GET responses reused without executing the handler for this caller.",
	}, []string{"surface", "source"})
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

func registerDirectRequests() {
	registry.MustRegister(directReceived, directInFlight, directFinished, directReuse, threadFailures)
}

// DirectRequests caches the finite label set once at API startup. Other
// binaries should not expose zero-valued series for an absent handler.
type DirectRequests struct {
	started  prometheus.Counter
	active   prometheus.Gauge
	finished map[string]prometheus.Counter
}

func NativeRequests() map[string]*DirectRequests {
	ensureRegistered()
	for _, cause := range threadFailureCauses {
		threadFailures.WithLabelValues(cause)
	}
	directReuse.WithLabelValues("note_summary", "cache")
	directReuse.WithLabelValues("note_summary", "flight")
	result := map[string]*DirectRequests{}
	for _, surface := range []string{"event_by_id", "profile_by_pubkey", "note_summary", "profile_summary", "thread_focus"} {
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

// IncNativeThreadFocusFailure counts query outcomes independently of HTTP status.
func IncNativeThreadFocusFailure(cause string) {
	ensureRegistered()
	if !slices.Contains(threadFailureCauses, cause) {
		cause = "other"
	}
	threadFailures.WithLabelValues(cause).Inc()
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

// ObserveNoteSummaryReuse counts the source of a reused response separately
// from the request terminal result, including shared non-cacheable failures.
func ObserveNoteSummaryReuse(joined bool) {
	ensureRegistered()
	source := "cache"
	if joined {
		source = "flight"
	}
	directReuse.WithLabelValues("note_summary", source).Inc()
}
