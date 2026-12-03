package restyprom

import (
	"errors"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/shengyanli1982/resty"
)

// Compile-time proof that prometheusRecorder satisfies the core contract.
var _ resty.MetricsRecorder = (*prometheusRecorder)(nil)

// registerOrReuse registers c with reg, reusing the already-registered
// collector when reg reports a prometheus.AlreadyRegisteredError (multiple
// clients sharing one registry). It returns the collector to use and whether
// this call registered it (ownership); ownership drives Unregister, which
// only removes collectors registered by the owning instance (15-eco §3.2).
//
// The type parameter is the concrete collector type (for example
// *prometheus.CounterVec): on reuse, ExistingCollector is asserted back to
// that type. Any other registration error, or an existing collector of an
// unexpected type, degrades to the zero collector with ownership false, so
// recording becomes a silent no-op instead of panicking or blocking the
// request path.
func registerOrReuse[T prometheus.Collector](reg prometheus.Registerer, c T) (T, bool) {
	err := reg.Register(c)
	if err == nil {
		return c, true // Registered by this instance: owned.
	}
	var are prometheus.AlreadyRegisteredError
	if errors.As(err, &are) {
		existing, ok := are.ExistingCollector.(T)
		if ok {
			return existing, false // Reuse the existing collector: not owned.
		}
	}
	// Other registration errors: zero collector, ownership false (no-op).
	var zero T
	return zero, false
}

// prometheusRecorder implements resty.MetricsRecorder on top of Prometheus
// collectors (15-eco §3.3). All methods are safe for concurrent use because
// the underlying collectors are.
type prometheusRecorder struct {
	reg prometheus.Registerer
	cfg *config

	// Collectors.
	requestsTotal   *prometheus.CounterVec
	requestDuration *prometheus.HistogramVec
	retriesTotal    *prometheus.CounterVec
	activeRequests  *prometheus.GaugeVec

	// Ownership tracking (aligned with orbit's ownedXxx bool pattern):
	// only collectors registered by this instance may be unregistered.
	ownedRequests bool
	ownedDuration bool
	ownedRetries  bool
	ownedActive   bool
}

// init builds the collectors from the resolved config and registers them
// fault-tolerantly via registerOrReuse.
func (r *prometheusRecorder) init() {
	labels := []string{"method", "host", "status_code"}

	r.requestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace:   r.cfg.namespace,
		Subsystem:   r.cfg.subsystem,
		Name:        "requests_total",
		Help:        "Total number of HTTP requests completed.",
		ConstLabels: r.cfg.constLabel,
	}, labels)

	r.requestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace:   r.cfg.namespace,
		Subsystem:   r.cfg.subsystem,
		Name:        "request_duration_seconds",
		Help:        "HTTP request duration in seconds.",
		Buckets:     r.cfg.buckets,
		ConstLabels: r.cfg.constLabel,
	}, labels)

	r.retriesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace:   r.cfg.namespace,
		Subsystem:   r.cfg.subsystem,
		Name:        "retries_total",
		Help:        "Total number of HTTP request retries.",
		ConstLabels: r.cfg.constLabel,
	}, []string{"method", "host"})

	r.activeRequests = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace:   r.cfg.namespace,
		Subsystem:   r.cfg.subsystem,
		Name:        "active_requests",
		Help:        "Number of active HTTP requests.",
		ConstLabels: r.cfg.constLabel,
	}, []string{"method", "host"})

	// Fault-tolerant registration (15-eco §3.2/§3.3).
	r.requestsTotal, r.ownedRequests = registerOrReuse(r.reg, r.requestsTotal)
	r.requestDuration, r.ownedDuration = registerOrReuse(r.reg, r.requestDuration)
	r.retriesTotal, r.ownedRetries = registerOrReuse(r.reg, r.retriesTotal)
	r.activeRequests, r.ownedActive = registerOrReuse(r.reg, r.activeRequests)
}

// RecordRequest records one completed request (including all of its retries)
// into requests_total and request_duration_seconds. err is accepted to
// satisfy the resty.MetricsRecorder contract; this metric set classifies
// outcomes through the status_code label only (15-eco §3.3).
func (r *prometheusRecorder) RecordRequest(method, host string, statusCode int, duration time.Duration, err error) {
	sc := strconv.Itoa(statusCode)
	if r.requestsTotal != nil {
		r.requestsTotal.WithLabelValues(method, host, sc).Inc()
	}
	if r.requestDuration != nil {
		r.requestDuration.WithLabelValues(method, host, sc).Observe(duration.Seconds())
	}
}

// RecordRetry increments retries_total. attempt is accepted to satisfy the
// contract; the counter aggregates retry events across attempts (15-eco §3.3).
func (r *prometheusRecorder) RecordRetry(method, host string, attempt int) {
	if r.retriesTotal != nil {
		r.retriesTotal.WithLabelValues(method, host).Inc()
	}
}

// RecordActiveRequests applies delta (+n/-n) to the active_requests gauge.
func (r *prometheusRecorder) RecordActiveRequests(method, host string, delta int) {
	if r.activeRequests == nil {
		return
	}
	if delta > 0 {
		r.activeRequests.WithLabelValues(method, host).Add(float64(delta))
	} else {
		r.activeRequests.WithLabelValues(method, host).Sub(float64(-delta))
	}
}

// Unregister removes the collectors owned by this recorder instance from the
// registry. Reused collectors of a shared registry are left registered. It is
// a safe no-op when the recorder degraded to no-op collectors.
//
// Note: 15-eco §3.3 sketches a type assertion to prometheus.Unregisterer, but
// client_golang (v1.19.1, pinned by 15-eco §7.3) has no such type:
// Unregister(Collector) bool is part of the prometheus.Registerer interface
// itself, so the owned collectors are unregistered directly.
func (r *prometheusRecorder) Unregister() {
	if r.ownedRequests {
		r.reg.Unregister(r.requestsTotal)
	}
	if r.ownedDuration {
		r.reg.Unregister(r.requestDuration)
	}
	if r.ownedRetries {
		r.reg.Unregister(r.retriesTotal)
	}
	if r.ownedActive {
		r.reg.Unregister(r.activeRequests)
	}
}
