package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var ingestorBackgroundLoopPanicsTotal *prometheus.CounterVec
var continuousIngestFrames *prometheus.CounterVec
var continuousIngestHeld prometheus.Gauge
var continuousIngestPhase *prometheus.HistogramVec
var ingestClassOutcomes *prometheus.CounterVec
var ingestLinkedDeletionShapes *prometheus.CounterVec
var ingestRelaySlotAssignment *prometheus.GaugeVec
var ingestRelaySlotAttempts *prometheus.CounterVec
var ingestRelaySlotOutcomes *prometheus.CounterVec

func registerIngestorLoopMetrics() {
	ingestorBackgroundLoopPanicsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nostrmash_ingestor_background_loop_panics_total",
			Help: "Panics recovered in ingestor background loops. Live ingest keeps running.",
		},
		[]string{"loop"},
	)
	continuousIngestFrames = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_ingest_continuous_frames_total",
		Help: "Frames reaching guarded admission, admitted to the processor, or completing processor handling, by lane. Completed handling includes rejections and duplicates.",
	}, []string{"lane", "stage"})
	continuousIngestHeld = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "nostrmash_ingest_continuous_held",
		Help: "Whether the continuous ingestor's latest lease and mount check held intake.",
	})
	continuousIngestPhase = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "nostrmash_ingest_continuous_phase_seconds",
		Help:    "Time spent waiting for the lease, write slot or rate token, or running the guarded processor, by lane. Waits include cancelled attempts.",
		Buckets: []float64{.001, .005, .01, .025, .05, .1, .2, .5, 1, 2, 5, 15, 30, 60},
	}, []string{"lane", "phase"})
	ingestClassOutcomes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_ingest_class_outcomes_total",
		Help: "Observed guarded ingestion results by bounded lane and verified kind class. Checkpoint errors can overlap an outcome.",
	}, []string{"lane", "kind", "outcome"})
	ingestLinkedDeletionShapes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_ingest_linked_deletion_shapes_total",
		Help: "Verified untrusted deletion observations by lane and shape, before any optional target read.",
	}, []string{"lane", "shape"})
	ingestRelaySlotAssignment = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nostrmash_ingest_live_relay_slot_assignment",
		Help: "Process-local assignment number for a guarded relay slot, or zero when it is inactive. Compare counter deltas only within an assignment.",
	}, []string{"slot"})
	ingestRelaySlotAttempts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_ingest_live_relay_slot_attempts_total",
		Help: "Guarded ingest attempts by reusable relay slot after obtaining an admission token.",
	}, []string{"slot"})
	ingestRelaySlotOutcomes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_ingest_live_relay_slot_outcomes_total",
		Help: "Guarded outcomes by reusable relay slot and verified kind class. Checkpoint errors can overlap an outcome.",
	}, []string{"slot", "kind", "outcome"})
	registry.MustRegister(ingestorBackgroundLoopPanicsTotal, continuousIngestFrames, continuousIngestHeld,
		continuousIngestPhase, ingestClassOutcomes, ingestLinkedDeletionShapes,
		ingestRelaySlotAssignment, ingestRelaySlotAttempts, ingestRelaySlotOutcomes)
}

func IncContinuousIngestFrame(lane, stage string) {
	ensureRegistered()
	continuousIngestFrames.WithLabelValues(lane, stage).Inc()
}

func ObserveContinuousIngestPhase(lane, phase string, elapsed time.Duration) {
	ensureRegistered()
	continuousIngestPhase.WithLabelValues(lane, phase).Observe(elapsed.Seconds())
}

func SetContinuousIngestHeld(held bool) {
	ensureRegistered()
	if held {
		continuousIngestHeld.Set(1)
		return
	}
	continuousIngestHeld.Set(0)
}

func IncIngestorBackgroundLoopPanic(loop string) {
	ensureRegistered()
	if loop == "" {
		loop = "unknown"
	}
	ingestorBackgroundLoopPanicsTotal.WithLabelValues(loop).Inc()
}

func IncIngestClassOutcome(lane, kind, outcome string) {
	ensureRegistered()
	ingestClassOutcomes.WithLabelValues(lane, kind, outcome).Inc()
}

func IncIngestLinkedDeletionShape(lane, shape string) {
	ensureRegistered()
	ingestLinkedDeletionShapes.WithLabelValues(lane, shape).Inc()
}

func SetIngestRelaySlotAssignment(slot string, assignment uint64) {
	ensureRegistered()
	ingestRelaySlotAssignment.WithLabelValues(slot).Set(float64(assignment))
	ingestRelaySlotAttempts.WithLabelValues(slot)
}

func IncIngestRelaySlotAttempt(slot string) {
	ensureRegistered()
	ingestRelaySlotAttempts.WithLabelValues(slot).Inc()
}

func IncIngestRelaySlotOutcome(slot, kind, outcome string) {
	ensureRegistered()
	ingestRelaySlotOutcomes.WithLabelValues(slot, kind, outcome).Inc()
}
