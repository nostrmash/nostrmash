package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var profileDirtyRows *prometheus.CounterVec

var (
	queueOperationDuration       *prometheus.HistogramVec
	queueOperationErrors         *prometheus.CounterVec
	workerQueueBacklogAgeSeconds prometheus.Gauge

	staleRecoveryRecoveredTotal    *prometheus.CounterVec
	staleRecoveryDeadLetteredTotal *prometheus.CounterVec
	staleRecoveryDuration          *prometheus.HistogramVec

	authorAnalyticsSweeperBatchDuration *prometheus.HistogramVec
	authorAnalyticsSweeperProcessed     *prometheus.CounterVec

	meilisearchSweeperBatchDuration *prometheus.HistogramVec
	meilisearchSweeperProcessed     *prometheus.CounterVec

	profileStatsSweeperBatchDuration *prometheus.HistogramVec
	profileStatsSweeperProcessed     *prometheus.CounterVec
	profileStatsClaimDuration        *prometheus.HistogramVec
	profileStatsExpiredClaims        prometheus.Counter

	authorAnalyticsPending          prometheus.Gauge
	authorAnalyticsPendingOldestAge prometheus.Gauge
	profileStatsPending             prometheus.Gauge
	profileStatsPendingOldestAge    prometheus.Gauge
)

func registerQueueMetrics() {
	queueOperationDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "nostrmash_queue_operation_duration_seconds",
			Help:    "Latency of queue/job operations by operation and result.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"operation", "result"},
	)
	queueOperationErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_queue_operation_errors_total",
			Help: "Total queue/job operation errors by operation.",
		},
		[]string{"operation"},
	)
	workerQueueBacklogAgeSeconds = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "nostrmash_worker_queue_backlog_oldest_pending_age_seconds",
			Help: "Age in seconds of the oldest pending worker queue job.",
		},
	)
	staleRecoveryRecoveredTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_worker_stale_recovery_recovered_total",
			Help: "Stale running jobs recovered back to pending by queue recovery loops.",
		},
		[]string{"worker_pool"},
	)
	staleRecoveryDeadLetteredTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_worker_stale_recovery_dead_lettered_total",
			Help: "Stale running jobs dead-lettered by queue recovery loops.",
		},
		[]string{"worker_pool"},
	)
	staleRecoveryDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "nostrmash_worker_stale_recovery_duration_seconds",
			Help:    "Duration of stale running queue recovery operations.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"worker_pool", "result"},
	)
	authorAnalyticsSweeperBatchDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "nostrmash_worker_author_analytics_sweeper_batch_duration_seconds",
			Help:    "Duration of author-analytics sweeper batches by result.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"result"},
	)
	authorAnalyticsSweeperProcessed = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_worker_author_analytics_sweeper_processed_total",
			Help: "Pubkeys whose author-analytics rebuild succeeded via the sweeper, by result.",
		},
		[]string{"result"},
	)
	meilisearchSweeperBatchDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "nostrmash_worker_meilisearch_sweeper_batch_duration_seconds",
			Help:    "Duration of Meilisearch sweeper batches by result.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"result"},
	)
	meilisearchSweeperProcessed = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_worker_meilisearch_sweeper_processed_total",
			Help: "Events successfully synced to Meilisearch via the sweeper, by result.",
		},
		[]string{"result"},
	)
	profileDirtyRows = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_profile_stats_dirty_rows_total",
		Help: "Rows inserted or refreshed in the profile stats backlog by committed producer, excluding coalesced marks.",
	}, []string{"producer"})
	registry.MustRegister(profileDirtyRows)

	profileStatsSweeperBatchDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "nostrmash_worker_profile_stats_sweeper_batch_duration_seconds",
			Help:    "Duration of profile-stats sweeper batches by result.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"result"},
	)
	profileStatsSweeperProcessed = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_worker_profile_stats_sweeper_processed_total",
			Help: "Pubkeys whose profile-stats recompute succeeded via the sweeper, by result.",
		},
		[]string{"result"},
	)
	profileStatsClaimDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "nostrmash_worker_profile_stats_claim_duration_seconds",
		Help:    "Time from a profile-stats claim to completion, deferral, or error.",
		Buckets: prometheus.DefBuckets,
	}, []string{"result"})
	profileStatsExpiredClaims = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "nostrmash_worker_profile_stats_expired_claims_total",
		Help: "Profile-stats claims replaced after their recovery lease expired.",
	})
	authorAnalyticsPending = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "nostrmash_pending_author_analytics_recomputes",
			Help: "Rows waiting in pending_author_analytics_recomputes.",
		},
	)
	authorAnalyticsPendingOldestAge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "nostrmash_pending_author_analytics_oldest_age_seconds",
			Help: "Age in seconds of the oldest pending_author_analytics_recomputes row.",
		},
	)
	profileStatsPending = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "nostrmash_pending_profile_stats_recomputes",
			Help: "Rows waiting in pending_profile_stats_recomputes.",
		},
	)
	profileStatsPendingOldestAge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "nostrmash_pending_profile_stats_oldest_age_seconds",
			Help: "Age in seconds of the oldest pending_profile_stats_recomputes row.",
		},
	)

	registry.MustRegister(
		queueOperationDuration,
		queueOperationErrors,
		workerQueueBacklogAgeSeconds,
		staleRecoveryRecoveredTotal,
		staleRecoveryDeadLetteredTotal,
		staleRecoveryDuration,
		authorAnalyticsSweeperBatchDuration,
		authorAnalyticsSweeperProcessed,
		meilisearchSweeperBatchDuration,
		meilisearchSweeperProcessed,
		profileStatsSweeperBatchDuration,
		profileStatsSweeperProcessed,
		profileStatsClaimDuration,
		profileStatsExpiredClaims,
		authorAnalyticsPending,
		authorAnalyticsPendingOldestAge,
		profileStatsPending,
		profileStatsPendingOldestAge,
	)
}

// SetAuthorAnalyticsBacklog publishes the pending author-analytics queue
// depth and the age of its oldest row.
func SetAuthorAnalyticsBacklog(backlog int64, oldestAgeSeconds float64) {
	ensureRegistered()
	if backlog < 0 {
		backlog = 0
	}
	if oldestAgeSeconds < 0 {
		oldestAgeSeconds = 0
	}
	authorAnalyticsPending.Set(float64(backlog))
	authorAnalyticsPendingOldestAge.Set(oldestAgeSeconds)
}

// SetProfileStatsBacklog publishes the pending profile-stats queue depth
// and the age of its oldest row.
func SetProfileStatsBacklog(backlog int64, oldestAgeSeconds float64) {
	ensureRegistered()
	if backlog < 0 {
		backlog = 0
	}
	if oldestAgeSeconds < 0 {
		oldestAgeSeconds = 0
	}
	profileStatsPending.Set(float64(backlog))
	profileStatsPendingOldestAge.Set(oldestAgeSeconds)
}

func ObserveQueueOperation(operation, result string, d time.Duration) {
	ensureRegistered()
	queueOperationDuration.WithLabelValues(operation, result).Observe(d.Seconds())
	if result == "error" {
		queueOperationErrors.WithLabelValues(operation).Inc()
	}
}

func SetWorkerQueueBacklogOldestPendingAge(seconds float64) {
	ensureRegistered()
	if seconds < 0 {
		seconds = 0
	}
	workerQueueBacklogAgeSeconds.Set(seconds)
}

func AddStaleRecoveryRecovered(workerPool string, count int) {
	ensureRegistered()
	if count <= 0 {
		return
	}
	staleRecoveryRecoveredTotal.WithLabelValues(workerPool).Add(float64(count))
}

func AddStaleRecoveryDeadLettered(workerPool string, count int) {
	ensureRegistered()
	if count <= 0 {
		return
	}
	staleRecoveryDeadLetteredTotal.WithLabelValues(workerPool).Add(float64(count))
}

func ObserveStaleRecoveryDuration(workerPool, result string, d time.Duration) {
	ensureRegistered()
	staleRecoveryDuration.WithLabelValues(workerPool, result).Observe(d.Seconds())
}

// ObserveAuthorAnalyticsSweeperBatch records duration and outcome of one
// author-analytics sweeper batch. processed counts how many pubkeys were
// successfully rebuilt in that batch (errors are surfaced via result).
func ObserveAuthorAnalyticsSweeperBatch(result string, processed int, d time.Duration) {
	ensureRegistered()
	authorAnalyticsSweeperBatchDuration.WithLabelValues(result).Observe(d.Seconds())
	if processed > 0 {
		authorAnalyticsSweeperProcessed.WithLabelValues(result).Add(float64(processed))
	}
}

// ObserveMeilisearchSweeperBatch records duration and outcome of one
// Meilisearch sweeper batch. processed counts how many events were
// successfully synced to Meilisearch in that batch.
func ObserveMeilisearchSweeperBatch(result string, processed int, d time.Duration) {
	ensureRegistered()
	meilisearchSweeperBatchDuration.WithLabelValues(result).Observe(d.Seconds())
	if processed > 0 {
		meilisearchSweeperProcessed.WithLabelValues(result).Add(float64(processed))
	}
}

// ObserveProfileStatsSweeperBatch records duration and outcome of one
// profile-stats sweeper batch. processed counts how many pubkeys had
// both ProjectProfilePublicStats and ProjectProfileDiscoveryStats
// successfully recomputed in that batch.
func ObserveProfileStatsSweeperBatch(result string, processed int, d time.Duration) {
	ensureRegistered()
	profileStatsSweeperBatchDuration.WithLabelValues(result).Observe(d.Seconds())
	if processed > 0 {
		profileStatsSweeperProcessed.WithLabelValues(result).Add(float64(processed))
	}
}

// ObserveProfileStatsClaim records time spent on a claim by processing outcome.
func ObserveProfileStatsClaim(result string, d time.Duration) {
	ensureRegistered()
	profileStatsClaimDuration.WithLabelValues(result).Observe(d.Seconds())
}

// IncProfileStatsExpiredClaim counts replacement of an expired claim.
func IncProfileStatsExpiredClaim() {
	ensureRegistered()
	profileStatsExpiredClaims.Inc()
}

// ObserveProfileDirtyRows counts committed dirty marks from bounded producer labels.
func ObserveProfileDirtyRows(producer string, rows int64) {
	ensureRegistered()
	profileDirtyRows.WithLabelValues(producer).Add(float64(rows))
}
