package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	contactListCrawlRelayPages   *prometheus.CounterVec
	contactListCrawlRelayBytes   prometheus.Counter
	contactListCrawlConfig       *prometheus.GaugeVec
	contactListCrawlRunning      *prometheus.GaugeVec
	contactListCrawlLastCycle    *prometheus.GaugeVec
	contactListCrawlLastRecorded *prometheus.GaugeVec
	contactListCrawlQueueDepth   *prometheus.GaugeVec
	contactListCrawlCyclesTotal  *prometheus.CounterVec
	contactListCrawlPubkeysTotal *prometheus.CounterVec
	contactListCrawlTagsEnqueued prometheus.Counter
	contactListCrawlObservedWAL  *prometheus.HistogramVec
)

func registerContactListCrawlMetrics() {
	contactListCrawlRelayPages = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_contact_list_crawl_relay_pages_total",
		Help: "Contact-list crawl transport pages by outcome.",
	}, []string{"outcome"})
	contactListCrawlRelayBytes = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "nostrmash_contact_list_crawl_relay_bytes_total",
		Help: "Received contact-list crawl application frame bytes, including incomplete pages.",
	})

	// Vectors are instantiated by the ingestor. Other binary roles must not
	// export zeros that can be mistaken for an ingestor with crawling disabled.
	contactListCrawlConfig = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nostrmash_contact_list_crawl_config",
		Help: "Effective contact-list crawler configuration from the ingestor, by setting.",
	}, []string{"setting"})
	contactListCrawlRunning = crawlStateGauge("running", "Whether the contact-list crawl loop is running.")
	contactListCrawlLastCycle = crawlStateGauge("last_cycle_timestamp_seconds", "Unix time of the latest returned crawl cycle, including empty and failed cycles.")
	contactListCrawlLastRecorded = crawlStateGauge("last_recorded_check_timestamp_seconds", "Unix time of the latest persisted crawl found or miss outcome. Legacy outcomes do not establish complete relay reconciliation.")

	contactListCrawlQueueDepth = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "nostrmash_contact_list_crawl_due_sample",
			Help: "Contact-list crawl rows in the oldest 1024 due rows, by hop.",
		},
		[]string{"hop"},
	)
	contactListCrawlCyclesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_contact_list_crawl_cycles_total",
			Help: "Contact-list crawl cycles by outcome.",
		},
		[]string{"outcome"},
	)
	contactListCrawlPubkeysTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_contact_list_crawl_pubkeys_total",
			Help: "Contact-list crawl pubkey fetches by outcome.",
		},
		[]string{"outcome"},
	)
	contactListCrawlTagsEnqueued = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "nostrmash_contact_list_crawl_tags_enqueued_total",
			Help: "Follow-list p-tags enqueued for a later contact-list crawl hop.",
		},
	)
	contactListCrawlObservedWAL = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "nostrmash_contact_list_crawl_observed_wal_bytes",
		Help:    "Cluster WAL insert position increase during a crawler write, including concurrent writers and aborted attempts.",
		Buckets: prometheus.ExponentialBuckets(4096, 2, 13),
	}, []string{"outcome"})
	registry.MustRegister(
		contactListCrawlObservedWAL,
		contactListCrawlRelayPages,
		contactListCrawlRelayBytes,
		contactListCrawlConfig,
		contactListCrawlRunning,
		contactListCrawlLastCycle,
		contactListCrawlLastRecorded,
		contactListCrawlQueueDepth,
		contactListCrawlCyclesTotal,
		contactListCrawlPubkeysTotal,
		contactListCrawlTagsEnqueued,
	)
}

func crawlStateGauge(suffix, help string) *prometheus.GaugeVec {
	return prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nostrmash_contact_list_crawl_" + suffix,
		Help: help,
	}, nil)
}

func SetContactListCrawlConfig(enabled bool, interval time.Duration, batchSize, seedBatch, maxHops, maxPending, maxRelaysPerAuthor int) {
	ensureRegistered()
	enabledValue := float64(0)
	if enabled {
		enabledValue = 1
	}
	contactListCrawlConfig.WithLabelValues("enabled").Set(enabledValue)
	contactListCrawlConfig.WithLabelValues("interval_seconds").Set(interval.Seconds())
	contactListCrawlConfig.WithLabelValues("batch_size").Set(float64(batchSize))
	contactListCrawlConfig.WithLabelValues("seed_batch").Set(float64(seedBatch))
	contactListCrawlConfig.WithLabelValues("max_hops").Set(float64(maxHops))
	contactListCrawlConfig.WithLabelValues("max_pending").Set(float64(maxPending))
	contactListCrawlConfig.WithLabelValues("max_relays_per_author").Set(float64(maxRelaysPerAuthor))
	SetContactListCrawlRunning(false)
	contactListCrawlLastCycle.WithLabelValues()
	contactListCrawlLastRecorded.WithLabelValues()
}

func SetContactListCrawlRunning(running bool) {
	ensureRegistered()
	gauge := contactListCrawlRunning.WithLabelValues()
	if running {
		gauge.Set(1)
	} else {
		gauge.Set(0)
	}
}

func RecordContactListCrawlCycle() {
	ensureRegistered()
	contactListCrawlLastCycle.WithLabelValues().SetToCurrentTime()
}

func RecordContactListCrawlCheck() {
	ensureRegistered()
	contactListCrawlLastRecorded.WithLabelValues().SetToCurrentTime()
}

func SetContactListCrawlQueueDepth(hop string, count float64) {
	ensureRegistered()
	if count < 0 {
		count = 0
	}
	contactListCrawlQueueDepth.WithLabelValues(hop).Set(count)
}

func IncContactListCrawlCycle(outcome string) {
	ensureRegistered()
	contactListCrawlCyclesTotal.WithLabelValues(outcome).Inc()
}

func IncContactListCrawlPubkey(outcome string) {
	ensureRegistered()
	contactListCrawlPubkeysTotal.WithLabelValues(outcome).Inc()
}

func AddContactListCrawlTagsEnqueued(count float64) {
	ensureRegistered()
	if count <= 0 {
		return
	}
	contactListCrawlTagsEnqueued.Add(count)
}

func ObserveContactListCrawlRelayPage(outcome string, bytesRead int64) {
	ensureRegistered()
	contactListCrawlRelayPages.WithLabelValues(outcome).Inc()
	if bytesRead > 0 {
		contactListCrawlRelayBytes.Add(float64(bytesRead))
	}
}

func ObserveContactCrawlWAL(bytes int64, committed bool) {
	ensureRegistered()
	outcome := "not_committed"
	if committed {
		outcome = "committed"
	}
	contactListCrawlObservedWAL.WithLabelValues(outcome).Observe(float64(bytes))
}
