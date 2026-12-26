package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// relayWindowSnapshotAgeSeconds mirrors the trust-snapshot staleness gauge
// (see trustSnapshotActiveAgeSeconds in trust.go) for the homepage's
// relay-window snapshots. Fed from the actual "home_window_24h" row via
// derivation.Handlers.RelayWindowSnapshotAge on every worker tick — success
// or failure — so it reflects true data staleness rather than the worker's
// own in-memory notion of "last successful run". Without this gauge, a
// stuck or silently-failing refresh loop has no signal beyond an old
// computed_at value on /api/v1/discovery/home that nobody is watching.
var relayWindowSnapshotAgeSeconds prometheus.Gauge

var ecosystemDailyDay, ecosystemDailyYesterdayComplete prometheus.Gauge
var ecosystemDailyAttempts *prometheus.CounterVec

var accountStatsSnapshotTimestamp prometheus.Gauge
var accountStatsRefreshFailures prometheus.Counter
var profileRelayReuse *prometheus.CounterVec

func registerDiscoveryMetrics() {
	relayWindowSnapshotAgeSeconds = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "nostrmash_relay_window_snapshot_age_seconds",
			Help: "Age in seconds since the homepage's home_window_24h relay-window snapshot was last computed. Drives the \"Updated Xd ago\" freshness label on / and /api/v1/discovery/home.",
		},
	)

	accountStatsSnapshotTimestamp = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "nostrmash_account_stats_snapshot_timestamp_seconds",
		Help: "Unix time of the last complete account statistics snapshot in PostgreSQL.",
	})
	accountStatsRefreshFailures = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "nostrmash_account_stats_snapshot_refresh_failures_total",
		Help: "Number of failed worker attempts to refresh account statistics.",
	})
	profileRelayReuse = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_profile_relay_reused_keys_total",
		Help: "Profile keys that reused a confirmed relay miss or shared a pending lookup.",
	}, []string{"reason"})
	ecosystemDailyDay = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "nostrmash_ecosystem_daily_latest_day_timestamp_seconds",
		Help: "UTC midnight of the latest day with a committed ecosystem daily rollup marker, or zero when absent.",
	})
	ecosystemDailyYesterdayComplete = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "nostrmash_ecosystem_daily_yesterday_complete",
		Help: "Whether the preceding UTC day has a committed ecosystem daily rollup marker.",
	})
	ecosystemDailyAttempts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_ecosystem_daily_attempts_total",
		Help: "Daily rollup checks and publication attempts by outcome.",
	}, []string{"result"})
	registry.MustRegister(ecosystemDailyDay, ecosystemDailyYesterdayComplete, ecosystemDailyAttempts)
	registry.MustRegister(relayWindowSnapshotAgeSeconds, accountStatsSnapshotTimestamp, accountStatsRefreshFailures, profileRelayReuse)
}

// SetRelayWindowSnapshotAge reports the current age of the homepage's
// relay-window snapshot. See RunRelayWindowSnapshotsLoop in
// internal/worker/runtime/background_loops.go for the call site.
func SetRelayWindowSnapshotAge(seconds float64) {
	ensureRegistered()
	if seconds < 0 {
		seconds = 0
	}
	relayWindowSnapshotAgeSeconds.Set(seconds)
}

func SetAccountStatsSnapshotTimestamp(timestamp float64) {
	ensureRegistered()
	accountStatsSnapshotTimestamp.Set(timestamp)
}

func IncAccountStatsRefreshFailures() {
	ensureRegistered()
	accountStatsRefreshFailures.Inc()
}

func ObserveProfileRelayReuse(cached, waiting int) {
	ensureRegistered()
	profileRelayReuse.WithLabelValues("confirmed_miss").Add(float64(cached))
	profileRelayReuse.WithLabelValues("in_flight").Add(float64(waiting))
}

func SetEcosystemDailyPublication(latest time.Time, complete bool) {
	ensureRegistered()
	if latest.IsZero() {
		ecosystemDailyDay.Set(0)
	} else {
		ecosystemDailyDay.Set(float64(latest.Unix()))
	}
	if complete {
		ecosystemDailyYesterdayComplete.Set(1)
	} else {
		ecosystemDailyYesterdayComplete.Set(0)
	}
}

func ObserveEcosystemDailyAttempt(result string) {
	ensureRegistered()
	ecosystemDailyAttempts.WithLabelValues(result).Inc()
}
