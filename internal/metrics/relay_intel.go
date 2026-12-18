package metrics

import "github.com/prometheus/client_golang/prometheus"

var (
	relayIntelRequests            *prometheus.CounterVec
	relayIntelDuration            *prometheus.HistogramVec
	relayIntelCache               *prometheus.CounterVec
	relayIntelProjections         *prometheus.CounterVec
	relayIntelDeclarers           *prometheus.GaugeVec
	relayIntelStatsAge            prometheus.Gauge
	relayIntelStatsFailures       *prometheus.CounterVec
	relayIntelBackfill            *prometheus.CounterVec
	relayIntelBackfillDone        *prometheus.GaugeVec
	relayIntelCapabilities        *prometheus.CounterVec
	relayIntelProbes              *prometheus.CounterVec
	relayIntelFallbacks           *prometheus.CounterVec
	relayIntelMembershipPending   prometheus.Gauge
	relayIntelMembershipUnchanged prometheus.Counter
	relayIntelOptimizeAdmission   *prometheus.CounterVec
	relayIntelOptimizeInFlight    prometheus.Gauge
)

func registerRelayIntelMetrics() {
	relayIntelRequests = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_relay_intel_requests_total",
			Help: "Relay intelligence API requests by endpoint and outcome.",
		},
		[]string{"endpoint", "outcome"},
	)
	relayIntelDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "nostrmash_relay_intel_request_duration_seconds",
			Help:    "Relay intelligence API latency by endpoint.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"endpoint"},
	)
	relayIntelCache = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_relay_intel_cache_lookups_total",
			Help: "In-process relay intelligence cache lookups.",
		},
		[]string{"result"},
	)
	relayIntelProjections = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_relay_intel_projection_events_total",
			Help: "Role projection attempts by bounded kind label and outcome.",
		},
		[]string{"kind", "outcome"},
	)
	relayIntelDeclarers = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "nostrmash_relay_intel_declarers",
			Help: "Distinct public-safe pubkeys declaring a fixed relay role.",
		},
		[]string{"role"},
	)
	relayIntelStatsAge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "nostrmash_relay_intel_stats_age_seconds",
			Help: "Age of the latest role-stat snapshot. Zero just after a successful refresh.",
		},
	)
	relayIntelStatsFailures = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_relay_intel_stats_refresh_failures_total",
			Help: "Failed relay statistics refresh attempts by phase.",
		},
		[]string{"phase"},
	)
	relayIntelBackfillDone = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "nostrmash_relay_intel_backfill_done",
			Help: "1 when the stored-event backfill for a fixed kind has finished.",
		},
		[]string{"kind"},
	)
	relayIntelBackfill = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_relay_intel_backfill_events_total",
			Help: "Stored events visited by the relay-role backfill.",
		},
		[]string{"outcome"},
	)
	relayIntelCapabilities = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_relay_intel_capability_observations_total",
			Help: "Stored capability observations by capability and status.",
		},
		[]string{"capability", "status"},
	)
	relayIntelProbes = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_relay_intel_probe_total",
			Help: "Active capability probes by class and outcome. Disabled unless configured.",
		},
		[]string{"class", "outcome"},
	)
	relayIntelFallbacks = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_relay_intel_fallbacks_total",
			Help: "Recommendation requests that used a fallback or had thin evidence.",
		},
		[]string{"reason"},
	)
	relayIntelMembershipPending = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "nostrmash_relay_intel_membership_integrity_pending",
			Help: "Live relay heads whose membership integrity metadata is not yet recorded. Zero means the historical upgrade pass has no remaining eligible heads.",
		},
	)
	relayIntelMembershipUnchanged = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "nostrmash_relay_intel_membership_unchanged_total",
		Help: "Already-correct rows left intact by successful relay membership reconciliation statements.",
	})
	relayIntelOptimizeAdmission = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_relay_intel_optimize_admission_total",
			Help: "Optimization admission decisions. rejected is a deliberate overload response, not a completed optimization.",
		},
		[]string{"result"},
	)
	relayIntelOptimizeInFlight = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "nostrmash_relay_intel_optimize_in_flight",
			Help: "Optimization requests currently holding a concurrency slot in this process.",
		},
	)
	registry.MustRegister(
		relayIntelRequests,
		relayIntelDuration,
		relayIntelCache,
		relayIntelProjections,
		relayIntelDeclarers,
		relayIntelStatsAge,
		relayIntelStatsFailures,
		relayIntelBackfill,
		relayIntelBackfillDone,
		relayIntelCapabilities,
		relayIntelProbes,
		relayIntelFallbacks,
		relayIntelMembershipPending,
		relayIntelMembershipUnchanged,
		relayIntelOptimizeAdmission,
		relayIntelOptimizeInFlight,
	)
}

func IncRelayIntelStatsRefreshFailure(phase string) {
	ensureRegistered()
	relayIntelStatsFailures.WithLabelValues(phase).Inc()
}

func ObserveRelayIntelRequest(endpoint, outcome string, seconds float64) {
	ensureRegistered()
	relayIntelRequests.WithLabelValues(boundRelayIntelEndpoint(endpoint), boundRelayIntelOutcome(outcome)).Inc()
	relayIntelDuration.WithLabelValues(boundRelayIntelEndpoint(endpoint)).Observe(seconds)
}

func IncRelayIntelCache(result string) {
	ensureRegistered()
	if result != "hit" && result != "miss" {
		result = "miss"
	}
	relayIntelCache.WithLabelValues(result).Inc()
}

func IncRelayIntelProjection(kind int, outcome string) {
	ensureRegistered()
	relayIntelProjections.WithLabelValues(boundRelayIntelKind(kind), boundRelayIntelOutcome(outcome)).Inc()
}

func SetRelayIntelDeclarers(role string, count float64) {
	ensureRegistered()
	relayIntelDeclarers.WithLabelValues(boundRelayIntelRole(role)).Set(count)
}

func SetRelayIntelStatsAge(seconds float64) {
	ensureRegistered()
	if seconds < 0 {
		seconds = 0
	}
	relayIntelStatsAge.Set(seconds)
}

func SetRelayIntelBackfillDone(kind int, done float64) {
	ensureRegistered()
	relayIntelBackfillDone.WithLabelValues(boundRelayIntelKind(kind)).Set(done)
}

func IncRelayIntelBackfill(outcome string) {
	ensureRegistered()
	relayIntelBackfill.WithLabelValues(boundRelayIntelOutcome(outcome)).Inc()
}

func IncRelayIntelCapability(capability, status string) {
	ensureRegistered()
	relayIntelCapabilities.WithLabelValues(boundToken(capability), boundToken(status)).Inc()
}

func IncRelayIntelProbe(class, outcome string) {
	ensureRegistered()
	switch outcome {
	case "deferred_transport", "accepted", "auth_required", "unauthorized", "payment_required", "rate_limited",
		"incomplete", "closed", "mismatched", "unavailable", "public", "inconclusive", "canceled":
	default:
		outcome = boundRelayIntelOutcome(outcome)
	}
	relayIntelProbes.WithLabelValues(boundToken(class), outcome).Inc()
}

func SetRelayIntelMembershipIntegrityPending(count float64) {
	ensureRegistered()
	if count < 0 {
		count = 0
	}
	relayIntelMembershipPending.Set(count)
}

func IncRelayIntelOptimizeAdmission(result string) {
	ensureRegistered()
	switch result {
	case "accepted", "rejected", "cancelled":
	default:
		result = "other"
	}
	relayIntelOptimizeAdmission.WithLabelValues(result).Inc()
}

func SetRelayIntelOptimizeInFlight(count float64) {
	ensureRegistered()
	if count < 0 {
		count = 0
	}
	relayIntelOptimizeInFlight.Set(count)
}

func IncRelayIntelFallback(reason string) {
	ensureRegistered()
	relayIntelFallbacks.WithLabelValues(boundToken(reason)).Inc()
}

func boundRelayIntelEndpoint(endpoint string) string {
	switch endpoint {
	case "roles", "rankings", "capabilities", "config", "diagnostics", "recommendations", "optimize", "verify":
		return endpoint
	default:
		return "other"
	}
}

func boundRelayIntelOutcome(outcome string) string {
	switch outcome {
	case "ok", "error", "empty", "fallback", "insufficient_evidence", "skipped", "applied", "malformed", "disabled", "timeout", "unsupported", "rejected", "cancelled":
		return outcome
	default:
		return "other"
	}
}

func boundRelayIntelKind(kind int) string {
	switch kind {
	case 3, 10002, 10006, 10007, 10012, 10013, 10050, 10051, 10063, 10102, 30002:
		return itoa(kind)
	default:
		return "other"
	}
}

func boundRelayIntelRole(role string) string {
	switch role {
	case "public_inbox", "public_outbox", "dm_inbox", "search", "blocked", "favorite",
		"relay_set", "keypackage", "blossom", "wiki":
		return role
	default:
		return "other"
	}
}

func boundToken(value string) string {
	switch value {
	case "hit", "miss", "ok", "error", "timeout", "unsupported", "verified", "observed",
		"advertised", "unknown", "stale", "restricted", "connect", "read_subscription",
		"write_accept", "write_retrieve", "search", "auth", "payment", "giftwrap",
		"retention", "nip11", "write", "global_fallback", "insufficient_evidence",
		"cohort_only", "stats_not_ready", "private_rejected":
		return value
	default:
		return "other"
	}
}

func itoa(value int) string {
	if value == 0 {
		return "0"
	}
	negative := value < 0
	if negative {
		value = -value
	}
	var buf [16]byte
	i := len(buf)
	for value > 0 {
		i--
		buf[i] = byte('0' + value%10)
		value /= 10
	}
	if negative {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func AddRelayIntelMembershipUnchanged(rows int64) {
	ensureRegistered()
	relayIntelMembershipUnchanged.Add(float64(rows))
}
