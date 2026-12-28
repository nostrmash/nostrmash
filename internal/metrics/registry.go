package metrics

import (
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	registry          = prometheus.NewRegistry()
	registerMetricsMu sync.Mutex
	metricsRegistered bool

	apiRequestsTotal             *prometheus.CounterVec
	apiRequestDuration           *prometheus.HistogramVec
	dbOperationDuration          *prometheus.HistogramVec
	dbOperationErrorsTotal       *prometheus.CounterVec
	ingestEventsTotal            *prometheus.CounterVec
	ingestSnapshot               *prometheus.GaugeVec
	ingestRelayPriorityDecisions *prometheus.CounterVec

	primalWSConnections     prometheus.Gauge
	primalWSREQLifecycle    *prometheus.CounterVec
	primalLookupOutcomes    *prometheus.CounterVec
	primalWSFramesTotal     *prometheus.CounterVec
	primalWSRequestsTotal   *prometheus.CounterVec
	primalWSRequestDuration *prometheus.HistogramVec

	ingestCheckpointFreshnessSeconds *prometheus.GaugeVec
	lookupLocalTotal                 *prometheus.CounterVec
	lookupInitialLocal               *prometheus.CounterVec
	exactEventRelayReuse             *prometheus.CounterVec
	noteRecovery                     *prometheus.CounterVec
	noteLookupLocality               *prometheus.CounterVec
	recoveredNoteRelayAge            *prometheus.HistogramVec
	recoveredNoteAge                 *prometheus.HistogramVec
	lookupFallbackTotal              *prometheus.CounterVec
	lookupFallbackLatency            *prometheus.HistogramVec
	lookupFallbackRejections         *prometheus.CounterVec
	lookupFallbackSlots              *prometheus.GaugeVec
	lookupFallbackSlotWait           *prometheus.HistogramVec
	lookupFallbackTimeouts           *prometheus.CounterVec
	directLookupOutcomes             *prometheus.CounterVec
	directLookupHTTPRejections       *prometheus.CounterVec
	noteSummaryAdmission             *prometheus.CounterVec
	lookupRelayPhaseDuration         *prometheus.HistogramVec
	lookupFallbackExecutionDuration  *prometheus.HistogramVec
	lookupRelayReadIssues            *prometheus.CounterVec
	profileRelayRefresh              *prometheus.CounterVec
	profileRelayHedge                *prometheus.CounterVec
	lookupRelayAttempts              *prometheus.CounterVec
	lookupRelayCoverage              *prometheus.CounterVec
	lookupRelayEvaluation            *prometheus.CounterVec
	lookupRelayRankingCandidates     *prometheus.GaugeVec
	lookupRelayRankingEvidence       *prometheus.GaugeVec
	lookupRelayTrialUsableDuration   *prometheus.HistogramVec
	publicResponseCacheLookupsTotal  *prometheus.CounterVec
)

func Handler() http.Handler {
	ensureRegistered()
	return promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
}

func ensureRegistered() {
	registerMetricsMu.Lock()
	defer registerMetricsMu.Unlock()
	if metricsRegistered {
		return
	}

	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	registerCoreMetrics()
	registry.MustRegister(durability, durabilityOpen, durabilityBytes)
	registry.MustRegister(lookupBatchKeys)
	registerQueueMetrics()
	registerWorkerMetrics()
	registerWorkerLoopMetrics()
	registerTrustMetrics()
	registerIngestGateMetrics()
	registerBuildMetrics()
	registerStorageMetrics()
	registerAuthorMetadataMetrics()
	registerContactListCrawlMetrics()
	registerIngestorLoopMetrics()
	registerLookupAdmissionMetrics()
	registry.MustRegister(lookupSlotSeconds, lookupSlotReleases, profilePreBatchRefusals, lookupSlotWaitOverlap)
	registry.MustRegister(relayWaiterResults)
	registerLifecycleMetrics()
	registerMeiliMetrics()
	registerRelayRegistryMetrics()
	registerRelayIntelMetrics()
	registerAccountMetrics()
	registerHydrationMetrics()
	registerAPIMetrics()
	registerDirectRequests()
	registerDiscoveryMetrics()
	registerIncrementalStatsReconciliationMetrics()

	metricsRegistered = true
}

func registerCoreMetrics() {
	apiRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_api_requests_total",
			Help: "Total number of API requests.",
		},
		[]string{"method", "path_template", "status_code"},
	)
	apiRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "nostrmash_api_request_duration_seconds",
			Help:    "API request latency in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method", "path_template"},
	)
	dbOperationDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "nostrmash_db_operation_duration_seconds",
			Help: "Latency of critical DB operations by operation and result.",
			// DefBuckets top out at 10s. Retention statement_timeout is 15m,
			// and NostrMashRetentionBatchDurationHigh pages on a 30s p95.
			// Without buckets above 10s that quantile saturates at 10 and
			// the alert cannot fire. 900s matches the retention timeout.
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 900},
		},
		[]string{"operation", "result"},
	)
	dbOperationErrorsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_db_operation_errors_total",
			Help: "Total critical DB operation errors by operation.",
		},
		[]string{"operation"},
	)
	dbOperationErrorsTotal.WithLabelValues("nip05_mark_search_dirty")
	ingestEventsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_ingest_events_total",
			Help: "Total ingest events by outcome.",
		},
		[]string{"outcome"},
	)
	ingestSnapshot = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "nostrmash_ingest_snapshot_total",
			Help: "Latest ingest snapshot counters.",
		},
		[]string{"outcome"},
	)
	ingestRelayPriorityDecisions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_ingest_relay_priority_decisions_total",
			Help: "Relay prioritization decisions by source outcome.",
		},
		[]string{"outcome"},
	)
	primalWSConnections = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "nostrmash_primal_ws_connections",
			Help: "Current number of active Primal compatibility websocket connections.",
		},
	)
	primalWSREQLifecycle = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_primal_ws_req_lifecycle_total",
			Help: "Primal websocket REQ routing and response queue outcomes.",
		},
		[]string{"dialect", "stage", "result"},
	)
	primalLookupOutcomes = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_primal_lookup_outcomes_total",
			Help: "Logical lookup outcomes before Primal compatibility translation.",
		},
		[]string{"surface", "result"},
	)
	primalWSFramesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_primal_ws_frames_total",
			Help: "Total number of inbound websocket frames by type.",
		},
		[]string{"frame_type"},
	)
	primalWSRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_primal_ws_requests_total",
			Help: "Total number of processed Primal websocket requests by kind and outcome.",
		},
		[]string{"dialect", "funcall", "request_kind", "outcome"},
	)
	primalWSRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "nostrmash_primal_ws_request_duration_seconds",
			Help: "Latency of Primal websocket request handling by request kind.",
			// DefBuckets top out at 10s, which made feed calls that ran
			// longer look like a 10s p95. The extra buckets show whether
			// a slow request is 15s, 30s, or still running at 60s.
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 15, 30, 60},
		},
		[]string{"request_kind"},
	)
	ingestCheckpointFreshnessSeconds = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "nostrmash_ingest_checkpoint_freshness_seconds",
			Help: "Age in seconds since the latest durable ingest checkpoint update.",
		},
		[]string{"mode", "filter_group"},
	)
	lookupLocalTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_lookup_local_total",
			Help: "Local lookup outcomes for fallback-enabled surfaces.",
		},
		[]string{"surface", "result"},
	)
	lookupInitialLocal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_lookup_initial_local_total",
		Help: "Initial canonical reads, by surface, origin and outcome. Batch reads count one request.",
	}, []string{"surface", "origin", "result"})
	exactEventRelayReuse = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_lookup_event_relay_reuse_total",
		Help: "Exact event relay lookups served from an in-flight lookup or a completed miss.",
	}, []string{"result"})
	noteRecovery = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_note_recovery_total",
		Help: "Guarded note recovery outcomes by operation and failure reason.",
	}, []string{"stage", "result"})
	noteLookupLocality = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_note_lookup_locality_total",
		Help: "Local outcomes for sampled repeat exact note lookups.",
	}, []string{"result"})
	recoveredNoteAge = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "nostrmash_recovered_note_age_seconds",
		Help:    "Age of a verified kind-1 note recovered after a local miss, by admission disposition.",
		Buckets: []float64{300, 3600, 21600, 86400, 604800, 2592000},
	}, []string{"result"})
	recoveredNoteRelayAge = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "nostrmash_sampled_recovered_note_relay_age_seconds",
		Help:    "Age at the first attributable recovery of a sampled missing note, by configured lookup relay.",
		Buckets: []float64{300, 3600, 21600, 86400, 604800, 2592000},
	}, []string{"relay"})
	lookupFallbackTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_lookup_fallback_total",
			Help: "Fallback lookup outcomes by entity and result.",
		},
		[]string{"entity", "result"},
	)
	lookupFallbackLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "nostrmash_lookup_fallback_latency_seconds",
			Help: "Fallback lookup latency in seconds by entity.",
			// DefBuckets plus 1.5 and 2: the FallbackLatencyHigh alert
			// fires on p95 > 1.5s, and with no bucket boundary between 1
			// and 2.5 the interpolated p95 could not distinguish 1.1s from
			// 2.4s around the threshold.
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 1.5, 2, 2.5, 5, 10},
		},
		[]string{"entity"},
	)
	lookupFallbackRejections = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_lookup_fallback_rejections_total",
			Help: "Relay fallback lookups rejected before network work because lookup capacity was exhausted.",
		},
		[]string{"entity", "surface"},
	)
	lookupFallbackSlots = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nostrmash_lookup_fallback_slots_in_use",
		Help: "In-use bounded relay lookup slots by admission lane.",
	}, []string{"lane"})
	lookupFallbackSlotWait = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "nostrmash_lookup_fallback_direct_slot_wait_seconds",
		Help:    "Time spent obtaining a bounded wait position and slot after a direct lookup encountered full capacity.",
		Buckets: []float64{.001, .005, .01, .025, .05, .1, .15, .175, .2, .5},
	}, []string{"entity", "result"})
	lookupFallbackTimeouts = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_lookup_fallback_timeouts_total",
			Help: "Relay fallback lookups with at least one relay deadline exceeded, including lookups with partial results.",
		},
		[]string{"entity", "surface"},
	)
	directLookupOutcomes = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_direct_lookup_outcomes_total",
			Help: "Primary entity lookup outcomes by native API surface and coarse client type.",
		},
		[]string{"surface", "caller", "result"},
	)
	directLookupHTTPRejections = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_direct_lookup_http_rejections_total",
			Help: "Native primary lookup requests refused by HTTP middleware before handler or relay admission.",
		},
		[]string{"surface", "caller", "reason"},
	)
	noteSummaryAdmission = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_note_summary_guarded_admission_total",
			Help: "Guarded admission outcomes for recovered primary notes.",
		},
		[]string{"result"},
	)
	lookupRelayPhaseDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "nostrmash_lookup_relay_phase_duration_seconds",
			Help:    "Relay lookup connection and response duration by entity, relay group, phase, and result.",
			Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 1.5, 2, 2.5, 5},
		},
		[]string{"entity", "relay_group", "phase", "result"},
	)
	lookupFallbackExecutionDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "nostrmash_lookup_fallback_execution_duration_seconds",
			Help:    "Time spent querying relays after lookup admission, by entity, surface, and stop reason.",
			Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 1.5, 2, 2.5, 5},
		},
		[]string{"entity", "surface", "result"},
	)
	lookupRelayReadIssues = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_lookup_relay_read_issues_total",
			Help: "Reads with a protocol or validation issue, counted once per issue per relay read.",
		},
		[]string{"entity", "relay_group", "issue"},
	)
	profileRelayRefresh = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_lookup_profile_refresh_total",
			Help: "Outcomes of bounded background profile relay refreshes.",
		},
		[]string{"result"},
	)
	profileRelayHedge = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_lookup_profile_hedge_total",
			Help: "Whether the final relay was started or skipped after fresh profile results.",
		},
		[]string{"result"},
	)
	lookupRelayAttempts = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_lookup_relay_attempts_total",
			Help: "Selected relay attempts by entity, fixed startup pool position and dial or response outcome. Only cooldown outcomes mark a dial failure.",
		},
		[]string{"entity", "position", "result"},
	)
	lookupRelayCoverage = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_lookup_relay_coverage_total",
			Help: "Counts of relay destinations and bounded coverage decisions across fallback executions.",
		},
		[]string{"entity", "surface", "stage"},
	)
	lookupRelayEvaluation = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_lookup_relay_evaluation_total",
			Help: "Registry relay trials and selections based on their observations.",
		},
		[]string{"entity", "result"},
	)
	lookupRelayRankingCandidates = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "nostrmash_lookup_relay_ranking_candidates",
			Help: "Eligible ranking candidates and candidates with enough observations, including the incumbent.",
		},
		[]string{"entity", "state"},
	)
	lookupRelayRankingEvidence = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nostrmash_lookup_relay_ranking_evidence",
		Help: "Retained and distinct sampled observations for each bounded candidate position. Position one is the incumbent.",
	}, []string{"entity", "position", "measure"})
	lookupRelayTrialUsableDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "nostrmash_lookup_relay_trial_usable_seconds",
		Help:    "Time to a validated exact-event result or the usable profile comparison boundary in a read-only trial.",
		Buckets: []float64{.025, .05, .1, .2, .4, .75, 1, 1.5, 2, 3},
	}, []string{"entity"})
	publicResponseCacheLookupsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_public_response_cache_lookups_total",
			Help: "Public endpoint response cache lookups by family, endpoint, and result.",
		},
		[]string{"family", "endpoint", "result"},
	)

	registry.MustRegister(
		apiRequestsTotal,
		apiRequestDuration,
		dbOperationDuration,
		dbOperationErrorsTotal,
		ingestEventsTotal,
		ingestSnapshot,
		ingestRelayPriorityDecisions,
		primalWSConnections,
		primalWSREQLifecycle,
		primalLookupOutcomes,
		primalWSFramesTotal,
		primalWSRequestsTotal,
		primalWSRequestDuration,
		ingestCheckpointFreshnessSeconds,
		lookupLocalTotal,
		lookupInitialLocal,
		exactEventRelayReuse,
		noteRecovery,
		noteLookupLocality,
		recoveredNoteAge,
		recoveredNoteRelayAge,
		lookupFallbackTotal,
		lookupFallbackLatency,
		lookupFallbackRejections,
		lookupFallbackSlots,
		lookupFallbackSlotWait,
		lookupFallbackTimeouts,
		directLookupOutcomes,
		directLookupHTTPRejections,
		noteSummaryAdmission,
		lookupRelayPhaseDuration,
		lookupFallbackExecutionDuration,
		lookupRelayReadIssues,
		profileRelayRefresh,
		profileRelayHedge,
		lookupRelayAttempts,
		lookupRelayCoverage,
		lookupRelayEvaluation,
		lookupRelayRankingCandidates,
		lookupRelayRankingEvidence,
		lookupRelayTrialUsableDuration,
		publicResponseCacheLookupsTotal,
	)
}

func ObserveAPI(method, pathTemplate string, statusCode int, d time.Duration) {
	ensureRegistered()
	status := strconv.Itoa(statusCode)
	apiRequestsTotal.WithLabelValues(method, pathTemplate, status).Inc()
	apiRequestDuration.WithLabelValues(method, pathTemplate).Observe(d.Seconds())
}

func IncIngestOutcome(outcome string) {
	ensureRegistered()
	ingestEventsTotal.WithLabelValues(outcome).Inc()
}

func ObserveDBOperation(operation, result string, d time.Duration) {
	ensureRegistered()
	dbOperationDuration.WithLabelValues(operation, result).Observe(d.Seconds())
	if result == "error" {
		dbOperationErrorsTotal.WithLabelValues(operation).Inc()
	}
}

func SetIngestSnapshot(valid, duplicate, invalid uint64) {
	ensureRegistered()
	ingestSnapshot.WithLabelValues("valid").Set(float64(valid))
	ingestSnapshot.WithLabelValues("duplicate").Set(float64(duplicate))
	ingestSnapshot.WithLabelValues("invalid").Set(float64(invalid))
}

func IncIngestRelayPriorityDecision(outcome string) {
	ensureRegistered()
	ingestRelayPriorityDecisions.WithLabelValues(outcome).Inc()
}

func IncPrimalWSConnection() {
	ensureRegistered()
	primalWSConnections.Inc()
}

func DecPrimalWSConnection() {
	ensureRegistered()
	primalWSConnections.Dec()
}

func IncPrimalWSREQLifecycle(dialect, stage, result string) {
	ensureRegistered()
	primalWSREQLifecycle.WithLabelValues(dialect, stage, result).Inc()
}

func IncPrimalLookupOutcome(surface, result string) {
	ensureRegistered()
	primalLookupOutcomes.WithLabelValues(surface, result).Inc()
}

func IncPrimalWSFrame(frameType string) {
	ensureRegistered()
	primalWSFramesTotal.WithLabelValues(frameType).Inc()
}

func ObservePrimalWSRequest(requestKind, outcome string, d time.Duration) {
	ObservePrimalWSRequestLabeled("legacy", requestKind, requestKind, outcome, d)
}

func ObservePrimalWSRequestLabeled(dialect, funcall, requestKind, outcome string, d time.Duration) {
	ensureRegistered()
	if strings.TrimSpace(dialect) == "" {
		dialect = "legacy"
	}
	if strings.TrimSpace(funcall) == "" {
		funcall = requestKind
	}
	primalWSRequestsTotal.WithLabelValues(dialect, funcall, requestKind, outcome).Inc()
	primalWSRequestDuration.WithLabelValues(requestKind).Observe(d.Seconds())
}

func SetIngestCheckpointFreshness(mode, filterGroup string, seconds float64) {
	ensureRegistered()
	if seconds < 0 {
		seconds = 0
	}
	ingestCheckpointFreshnessSeconds.WithLabelValues(mode, filterGroup).Set(seconds)
}

func ObserveLookupLocal(surface string, hit bool) {
	ensureRegistered()
	result := "miss"
	if hit {
		result = "hit"
	}
	lookupLocalTotal.WithLabelValues(surface, result).Inc()
}

func IncLookupFallbackAttempt(entity string) {
	ensureRegistered()
	lookupFallbackTotal.WithLabelValues(entity, "attempt").Inc()
}

func IncLookupFallbackResult(entity, result string) {
	ensureRegistered()
	lookupFallbackTotal.WithLabelValues(entity, result).Inc()
}

func IncLookupFallbackSuccess(entity string) {
	ensureRegistered()
	lookupFallbackTotal.WithLabelValues(entity, "hit").Inc()
}

func IncLookupFallbackMiss(entity string) {
	ensureRegistered()
	lookupFallbackTotal.WithLabelValues(entity, "miss").Inc()
}

func IncLookupFallbackFailure(entity string) {
	ensureRegistered()
	lookupFallbackTotal.WithLabelValues(entity, "error").Inc()
}

func ObserveLookupFallbackLatency(entity string, d time.Duration) {
	ensureRegistered()
	lookupFallbackLatency.WithLabelValues(entity).Observe(d.Seconds())
}

func IncLookupFallbackRejection(entity, surface string) {
	ensureRegistered()
	lookupFallbackRejections.WithLabelValues(entity, surface).Inc()
}

func AddLookupFallbackSlots(lane string, change float64) {
	ensureRegistered()
	lookupFallbackSlots.WithLabelValues(lane).Add(change)
}

func ObserveLookupFallbackSlotWait(entity, result string, elapsed time.Duration, overlap string) {
	ensureRegistered()
	lookupFallbackSlotWait.WithLabelValues(entity, result).Observe(elapsed.Seconds())
	lookupSlotWaitOverlap.WithLabelValues(entity, result, overlap).Inc()
}

func IncLookupFallbackTimeout(entity, surface string) {
	ensureRegistered()
	lookupFallbackTimeouts.WithLabelValues(entity, surface).Inc()
}

func IncDirectLookupOutcome(surface, caller, result string) {
	ensureRegistered()
	directLookupOutcomes.WithLabelValues(surface, caller, result).Inc()
}

func IncDirectLookupHTTPRejection(surface, caller, reason string) {
	ensureRegistered()
	directLookupHTTPRejections.WithLabelValues(surface, caller, reason).Inc()
}

func IncLookupInitialLocal(surface, origin, result string) {
	ensureRegistered()
	lookupInitialLocal.WithLabelValues(surface, origin, result).Inc()
}

func IncExactEventRelayReuse(result string) {
	ensureRegistered()
	exactEventRelayReuse.WithLabelValues(result).Inc()
}

func IncNoteRecovery(stage, result string) {
	ensureRegistered()
	noteRecovery.WithLabelValues(stage, result).Inc()
}

func IncNoteLookupLocality(result string) {
	ensureRegistered()
	noteLookupLocality.WithLabelValues(result).Inc()
}

func ObserveSampledRecoveredNoteRelayAge(relay string, age time.Duration) {
	ensureRegistered()
	recoveredNoteRelayAge.WithLabelValues(relay).Observe(max(0, age.Seconds()))
}

func ObserveRecoveredNoteAge(result string, age time.Duration) {
	ensureRegistered()
	recoveredNoteAge.WithLabelValues(result).Observe(max(0, age.Seconds()))
}

func IncNoteSummaryAdmission(result string) {
	ensureRegistered()
	noteSummaryAdmission.WithLabelValues(result).Inc()
}

func ObserveLookupRelayPhase(entity, relayGroup, phase, result string, d time.Duration) {
	ensureRegistered()
	lookupRelayPhaseDuration.WithLabelValues(entity, relayGroup, phase, result).Observe(d.Seconds())
}

func ObserveLookupFallbackExecution(entity, surface, result string, d time.Duration) {
	ensureRegistered()
	lookupFallbackExecutionDuration.WithLabelValues(entity, surface, result).Observe(d.Seconds())
}

func IncLookupRelayReadIssue(entity, relayGroup, issue string) {
	ensureRegistered()
	lookupRelayReadIssues.WithLabelValues(entity, relayGroup, issue).Inc()
}

func IncProfileRelayRefresh(result string) {
	ensureRegistered()
	profileRelayRefresh.WithLabelValues(result).Inc()
}

func IncProfileRelayHedge(result string) {
	ensureRegistered()
	profileRelayHedge.WithLabelValues(result).Inc()
}

func AddLookupRelayCoverage(entity, surface, stage string, count int) {
	if count > 0 {
		ensureRegistered()
		lookupRelayCoverage.WithLabelValues(entity, surface, stage).Add(float64(count))
	}
}

func IncLookupRelayEvaluation(entity, result string) {
	ensureRegistered()
	lookupRelayEvaluation.WithLabelValues(entity, result).Inc()
}

func SetLookupRelayRankingEvidence(entity, position string, samples, distinct int) {
	ensureRegistered()
	lookupRelayRankingEvidence.WithLabelValues(entity, position, "retained").Set(float64(samples))
	lookupRelayRankingEvidence.WithLabelValues(entity, position, "distinct").Set(float64(distinct))
}

func ObserveLookupRelayTrialUsable(entity string, elapsed time.Duration) {
	ensureRegistered()
	lookupRelayTrialUsableDuration.WithLabelValues(entity).Observe(elapsed.Seconds())
}

func SetLookupRelayRankingCandidates(entity string, eligible, ready int) {
	ensureRegistered()
	lookupRelayRankingCandidates.WithLabelValues(entity, "eligible").Set(float64(eligible))
	lookupRelayRankingCandidates.WithLabelValues(entity, "ready").Set(float64(ready))
}

func ObservePublicResponseCacheLookup(family, endpoint string, hit bool) {
	ensureRegistered()
	result := "miss"
	if hit {
		result = "hit"
	}
	publicResponseCacheLookupsTotal.WithLabelValues(family, endpoint, result).Inc()
}

// IncLookupRelayAttempt takes fixed position and disposition labels only.
func IncLookupRelayAttempt(entity, position, result string) {
	ensureRegistered()
	lookupRelayAttempts.WithLabelValues(entity, position, result).Inc()
}
