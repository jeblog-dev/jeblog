// Package metrics holds the Prometheus metrics jeblog exposes.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Metrics is the set of jeblog metrics. Counters are incremented only by the
// replica that handled a record, so sum() over replicas gives cluster totals.
type Metrics struct {
	Registry *prometheus.Registry

	Records    *prometheus.CounterVec
	Skipped    *prometheus.CounterVec
	Deliveries *prometheus.CounterVec
	Throttled  *prometheus.CounterVec
	Claims     *prometheus.CounterVec
	LogErrors  prometheus.Counter
	QueueLen   prometheus.GaugeFunc
}

// New registers the metrics on a fresh registry.
func New(version string, queueLen func() float64) *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		Records: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jeblog_records_total",
			Help: "Records delivered by this replica, after deduplication between replicas: crashes, events and jeblog's own lifecycle reports.",
		}, []string{"kind", "namespace", "reason"}),
		Skipped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jeblog_records_skipped_total",
			Help: "Records this replica did not deliver, by cause: ignored, unrouted, peer (another replica delivered it), throttled.",
		}, []string{"kind", "cause"}),
		Deliveries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jeblog_deliveries_total",
			Help: "Deliveries to sinks by result: success, retry (failed for now, tried again later) or error (given up).",
		}, []string{"sink", "result"}),
		Throttled: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jeblog_throttled_total",
			Help: "Records held back by the throttle of a route.",
		}, []string{"route"}),
		Claims: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jeblog_claims_total",
			Help: "Attempts to claim a record by result: acquired, in_progress, done, takeover, error.",
		}, []string{"result"}),
		LogErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "jeblog_log_fetch_errors_total",
			Help: "Crashes whose logs could not be fetched.",
		}),
	}
	info := prometheus.NewGauge(prometheus.GaugeOpts{
		Name:        "jeblog_build_info",
		Help:        "Build information.",
		ConstLabels: prometheus.Labels{"version": version},
	})
	info.Set(1)
	reg.MustRegister(m.Records, m.Skipped, m.Deliveries, m.Throttled, m.Claims, m.LogErrors, info,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	if queueLen != nil {
		m.QueueLen = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "jeblog_queue_length",
			Help: "Records waiting to be processed.",
		}, queueLen)
		reg.MustRegister(m.QueueLen)
	}
	return m
}

// WatchEvents adds the number of records of events that the pipeline has
// not settled: not dropped, claimed or finished. While it is above zero the
// replica does not say that it has come any further with the events.
func (m *Metrics) WatchEvents(unsettled func() float64) {
	m.Registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "jeblog_events_unsettled",
		Help: "Records of events that this replica has made and neither dropped, claimed nor finished. While it is above zero, a starting replica is not told that this one has dealt with the events since.",
	}, unsettled))
}
