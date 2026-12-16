package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var ingestorBackgroundLoopPanicsTotal *prometheus.CounterVec
var continuousIngestFrames *prometheus.CounterVec
var continuousIngestHeld prometheus.Gauge
var continuousIngestPhase *prometheus.HistogramVec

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
	registry.MustRegister(ingestorBackgroundLoopPanicsTotal, continuousIngestFrames, continuousIngestHeld, continuousIngestPhase)
}

func IncContinuousIngestFrame(dynamic bool, stage string) {
	ensureRegistered()
	continuousIngestFrames.WithLabelValues(continuousIngestLane(dynamic), stage).Inc()
}

func ObserveContinuousIngestPhase(dynamic bool, phase string, elapsed time.Duration) {
	ensureRegistered()
	continuousIngestPhase.WithLabelValues(continuousIngestLane(dynamic), phase).Observe(elapsed.Seconds())
}

func continuousIngestLane(dynamic bool) string {
	if dynamic {
		return "registry"
	}
	return "configured"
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
