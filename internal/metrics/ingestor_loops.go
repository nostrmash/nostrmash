package metrics

import "github.com/prometheus/client_golang/prometheus"

var ingestorBackgroundLoopPanicsTotal *prometheus.CounterVec
var continuousIngestFrames *prometheus.CounterVec
var continuousIngestHeld prometheus.Gauge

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
	registry.MustRegister(ingestorBackgroundLoopPanicsTotal, continuousIngestFrames, continuousIngestHeld)
}

func IncContinuousIngestFrame(dynamic bool, stage string) {
	ensureRegistered()
	lane := "configured"
	if dynamic {
		lane = "registry"
	}
	continuousIngestFrames.WithLabelValues(lane, stage).Inc()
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
