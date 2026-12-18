package metrics

import "github.com/prometheus/client_golang/prometheus"

var lifecyclePreview *prometheus.CounterVec

func registerLifecycleMetrics() {
	lifecyclePreview = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nostrmash_lifecycle_preview_total",
		Help: "Observed lifecycle preview decisions by bounded application path and intent. Preview never changes admission or writes.",
	}, []string{"path", "intent"})
	registry.MustRegister(lifecyclePreview)
}

func IncLifecyclePreview(path, intent string) {
	ensureRegistered()
	lifecyclePreview.WithLabelValues(path, intent).Inc()
}
