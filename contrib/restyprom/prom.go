package restyprom

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/shengyanli1982/resty"
)

// Option configures the recorder created by NewRecorder.
type Option func(*config)

// config holds the resolved Option values of one recorder.
type config struct {
	namespace  string
	subsystem  string
	constLabel prometheus.Labels
	buckets    []float64
}

// WithNamespace sets the metric namespace (default "resty").
func WithNamespace(ns string) Option {
	return func(c *config) { c.namespace = ns }
}

// WithSubsystem sets the metric subsystem (default "http_client").
func WithSubsystem(ss string) Option {
	return func(c *config) { c.subsystem = ss }
}

// WithConstLabels sets constant labels attached to every metric of the
// recorder, for example prometheus.Labels{"service": "user-svc"}.
func WithConstLabels(labels prometheus.Labels) Option {
	return func(c *config) { c.constLabel = labels }
}

// WithBuckets sets custom buckets for the request duration histogram
// (default prometheus.DefBuckets).
func WithBuckets(buckets []float64) Option {
	return func(c *config) { c.buckets = buckets }
}

// NewRecorder creates a Prometheus-backed resty.MetricsRecorder and registers
// its collectors with reg (13-obs §3.2, 15-eco §3.1).
//
// reg MUST be a non-nil prometheus.Registerer. The interface type is accepted
// on purpose (instead of *prometheus.Registry) so that wrappers such as
// prometheus.WrapRegistererWith work. Metrics are registered once at
// construction time, never per request.
//
// Registration is fault-tolerant: a collector whose descriptor is already
// registered (multiple clients sharing one registry) is reused instead of
// causing a panic, and any other registration error degrades that collector
// to a silent no-op. See registerOrReuse for the full semantics.
//
// The returned value also carries an optional Unregister method that removes
// the collectors owned by this instance; see the package documentation for
// the assertion pattern.
func NewRecorder(reg prometheus.Registerer, opts ...Option) resty.MetricsRecorder {
	cfg := &config{
		namespace: "resty",
		subsystem: "http_client",
		buckets:   prometheus.DefBuckets,
	}
	for _, o := range opts {
		o(cfg)
	}
	r := &prometheusRecorder{reg: reg, cfg: cfg}
	r.init()
	return r
}
