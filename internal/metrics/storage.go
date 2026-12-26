package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	storageDatabaseBytes         prometheus.Gauge
	storageTableBytes            *prometheus.GaugeVec
	storageTableIndexBytes       *prometheus.GaugeVec
	storageTierBytes             *prometheus.GaugeVec
	storageTableRows             *prometheus.GaugeVec
	storagePressureRatio         prometheus.Gauge
	storagePressureLevel         prometheus.Gauge
	retentionPurgeRunsTotal      *prometheus.CounterVec
	retentionCyclesTotal         *prometheus.CounterVec
	retentionInterval            *prometheus.GaugeVec
	retentionLastSuccess         *prometheus.GaugeVec
	retentionConsecutiveFailures *prometheus.GaugeVec
	retentionPurgedRowsTotal     *prometheus.CounterVec
	retentionScanRowsTotal       *prometheus.CounterVec
	retentionScanWrapsTotal      *prometheus.CounterVec

	jobsRowsByStatusType        *prometheus.GaugeVec
	jobsOldestFinishedAgeByStat *prometheus.GaugeVec
)

var trustedCandidateRetentionDeferred *prometheus.GaugeVec

func registerStorageMetrics() {
	storageDatabaseBytes = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "nostrmash_storage_database_bytes",
			Help: "Current size in bytes of the active PostgreSQL database.",
		},
	)
	storageTableBytes = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "nostrmash_storage_table_bytes",
			Help: "Current size in bytes for tracked tables.",
		},
		[]string{"table"},
	)
	storageTableIndexBytes = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "nostrmash_storage_table_index_bytes",
			Help: "Current index size in bytes for tracked tables (pg_indexes_size).",
		},
		[]string{"table"},
	)
	storageTierBytes = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "nostrmash_storage_tier_bytes",
			Help: "Total bytes per storage tier (canonical/derived/operational). Bounded label set.",
		},
		[]string{"tier"},
	)
	storageTableRows = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "nostrmash_storage_table_rows",
			Help: "Current row count for tracked tables.",
		},
		[]string{"table"},
	)
	storagePressureRatio = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "nostrmash_storage_pressure_ratio",
			Help: "Database size as a fraction of the configured capacity budget (0..1+). 0 when capacity is unset.",
		},
	)
	storagePressureLevel = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "nostrmash_storage_pressure_level",
			Help: "Storage pressure level: 0 normal, 1 warn, 2 aggressive, 3 disable_hydration, 4 pause_candidate.",
		},
	)
	retentionInterval = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nostrmash_retention_run_interval_seconds", Help: "Configured interval for each enabled retention loop.",
	}, []string{"target"})
	retentionLastSuccess = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nostrmash_retention_last_success_timestamp_seconds", Help: "Unix time of the last successful retention cycle for cycle-aware targets and the last successful batch for other targets.",
	}, []string{"target"})
	retentionConsecutiveFailures = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nostrmash_retention_consecutive_failures", Help: "Consecutive failed cycles for cycle-aware targets and failed batches for other targets, reset by success.",
	}, []string{"target"})
	retentionPurgeRunsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_retention_purge_runs_total",
			Help: "Retention purge runs by target and result.",
		},
		[]string{"target", "result"},
	)
	retentionCyclesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_retention_cycles_total",
		Help: "Scheduled retention cycles by target and terminal result.",
	}, []string{"target", "result"})
	retentionPurgedRowsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_retention_purged_rows_total",
			Help: "Rows deleted by retention purges, by target table class.",
		},
		[]string{"target"},
	)
	retentionScanRowsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_retention_scan_rows_total",
		Help: "Rows scanned or changed by committed cursor pages, labeled by the persisted scan target.",
	}, []string{"target", "action"})
	retentionScanWrapsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_retention_scan_wraps_total",
		Help: "Committed cursor resets at the end of the scan keyspace.",
	}, []string{"target"})
	trustedCandidateRetentionDeferred = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nostrmash_trusted_candidate_retention_batch_deferred_rows",
		Help: "Rows selected but not deleted in the last successful candidate retention batch, including locked or refreshed rows.",
	}, []string{"projection"})
	jobsRowsByStatusType = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "nostrmash_jobs_rows",
			Help: "Current row count in the jobs queue by status and job_type. Cardinality is bounded by the known job-type enum (unknowns reported as job_type=\"other\").",
		},
		[]string{"status", "job_type"},
	)
	jobsOldestFinishedAgeByStat = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "nostrmash_jobs_oldest_finished_age_seconds",
			Help: "Age in seconds of the oldest terminal job by status. 0 when no terminal rows exist for the status.",
		},
		[]string{"status"},
	)

	registry.MustRegister(
		storageDatabaseBytes,
		storageTableBytes,
		storageTableIndexBytes,
		storageTierBytes,
		storageTableRows,
		storagePressureRatio,
		storagePressureLevel,
		retentionPurgeRunsTotal,
		retentionCyclesTotal,
		retentionInterval, retentionLastSuccess, retentionConsecutiveFailures,
		retentionPurgedRowsTotal,
		retentionScanRowsTotal,
		retentionScanWrapsTotal,
		trustedCandidateRetentionDeferred,
		jobsRowsByStatusType,
		jobsOldestFinishedAgeByStat,
	)
}

func SetStorageDatabaseBytes(bytes float64) {
	ensureRegistered()
	if bytes < 0 {
		bytes = 0
	}
	storageDatabaseBytes.Set(bytes)
}

func SetStorageTableBytes(table string, bytes float64) {
	ensureRegistered()
	if bytes < 0 {
		bytes = 0
	}
	storageTableBytes.WithLabelValues(table).Set(bytes)
}

func SetStorageTableIndexBytes(table string, bytes float64) {
	ensureRegistered()
	if bytes < 0 {
		bytes = 0
	}
	storageTableIndexBytes.WithLabelValues(table).Set(bytes)
}

func SetStorageTierBytes(tier string, bytes float64) {
	ensureRegistered()
	if bytes < 0 {
		bytes = 0
	}
	storageTierBytes.WithLabelValues(tier).Set(bytes)
}

func SetStorageTableRows(table string, rows float64) {
	ensureRegistered()
	if rows < 0 {
		rows = 0
	}
	storageTableRows.WithLabelValues(table).Set(rows)
}

// SetStoragePressure publishes the current pressure ratio (db_bytes/capacity)
// and discrete level. Level enum is bounded (0..4).
func SetStoragePressure(ratio float64, level int) {
	ensureRegistered()
	if ratio < 0 {
		ratio = 0
	}
	storagePressureRatio.Set(ratio)
	storagePressureLevel.Set(float64(level))
}

// SetRetentionInterval declares an enabled target before it attempts any work.
func SetRetentionInterval(target string, interval time.Duration) {
	ensureRegistered()
	retentionInterval.WithLabelValues(target).Set(interval.Seconds())
	retentionPurgeRunsTotal.WithLabelValues(target, "error").Add(0)
	retentionPurgeRunsTotal.WithLabelValues(target, "ok").Add(0)
}

func IncRetentionPurgeRun(target, result string) {
	ensureRegistered()
	retentionPurgeRunsTotal.WithLabelValues(target, result).Inc()
	switch result {
	case "ok":
		retentionLastSuccess.WithLabelValues(target).SetToCurrentTime()
		retentionConsecutiveFailures.WithLabelValues(target).Set(0)
	case "error":
		retentionConsecutiveFailures.WithLabelValues(target).Inc()
	}
}

// IncRetentionPurgeBatch records a batch without updating cycle health.
func IncRetentionPurgeBatch(target, result string) {
	ensureRegistered()
	retentionPurgeRunsTotal.WithLabelValues(target, result).Inc()
}

// ObserveRetentionCycle updates health only at the end of a scheduled drain.
func ObserveRetentionCycle(target, result string) {
	ensureRegistered()
	retentionCyclesTotal.WithLabelValues(target, result).Inc()
	switch result {
	case "complete", "empty":
		retentionLastSuccess.WithLabelValues(target).SetToCurrentTime()
		retentionConsecutiveFailures.WithLabelValues(target).Set(0)
	case "error", "deadlock_exhausted", "deferred":
		retentionConsecutiveFailures.WithLabelValues(target).Inc()
	}
}

func AddRetentionPurgedRows(target string, rows int64) {
	ensureRegistered()
	if rows <= 0 {
		return
	}
	retentionPurgedRowsTotal.WithLabelValues(target).Add(float64(rows))
}

// ObserveCommittedRetentionScan records work only after the cursor and the
// page changes commit. A failed page must never appear to advance the scan.
func ObserveCommittedRetentionScan(target string, scanned, changed int64, wrapped bool) {
	ensureRegistered()
	retentionScanRowsTotal.WithLabelValues(target, "scanned").Add(float64(scanned))
	retentionScanRowsTotal.WithLabelValues(target, "changed").Add(float64(changed))
	wraps := retentionScanWrapsTotal.WithLabelValues(target)
	if wrapped {
		wraps.Inc()
	}
}

// SetJobsRows publishes the current row count for one (status, job_type)
// bucket in the jobs queue. Callers are expected to keep the job_type label
// space bounded (use "other" for anything not in the known enum).
func SetJobsRows(status, jobType string, count float64) {
	ensureRegistered()
	if count < 0 {
		count = 0
	}
	jobsRowsByStatusType.WithLabelValues(status, jobType).Set(count)
}

// ResetJobsRows zeroes any previously published (status, job_type) buckets so
// that disappearing combinations (e.g. a job_type whose backlog drained) do
// not stick at their last value forever.
func ResetJobsRows() {
	ensureRegistered()
	jobsRowsByStatusType.Reset()
}

// SetJobsOldestFinishedAgeSeconds publishes the age in seconds of the oldest
// terminal (succeeded/dead) jobs row by status. Used to detect a stuck or
// disabled retention loop.
func SetJobsOldestFinishedAgeSeconds(status string, seconds float64) {
	ensureRegistered()
	if seconds < 0 {
		seconds = 0
	}
	jobsOldestFinishedAgeByStat.WithLabelValues(status).Set(seconds)
}

// SetTrustedCandidateRetentionDeferred reports the selected rows left for a later pass.
func SetTrustedCandidateRetentionDeferred(projection string, rows int64) {
	ensureRegistered()
	trustedCandidateRetentionDeferred.WithLabelValues(projection).Set(float64(rows))
}
