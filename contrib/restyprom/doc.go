// Package restyprom provides a Prometheus-backed implementation of the
// resty.MetricsRecorder contract (13-obs §3, 15-eco §3).
//
// The resty core package keeps zero dependency on Prometheus. This package
// lives in its own Go module so users who do not need Prometheus never
// download github.com/prometheus/client_golang and its transitive
// dependencies.
//
// # Usage
//
// Create a recorder with NewRecorder and inject it into a resty client via
// Client.SetMetricsRecorder; expose the registry through the usual /metrics
// handler:
//
//	registry := prometheus.NewRegistry()
//	recorder := restyprom.NewRecorder(registry,
//	    restyprom.WithNamespace("myapp"),
//	    restyprom.WithConstLabels(prometheus.Labels{"service": "user-svc"}),
//	)
//	// client := resty.New().SetMetricsRecorder(recorder)
//
// # Metrics
//
// With the default namespace "resty" and subsystem "http_client" the
// recorder registers the following collectors (15-eco §3.3):
//
//	resty_http_client_requests_total            CounterVec   method, host, status_code
//	resty_http_client_request_duration_seconds  HistogramVec method, host, status_code
//	resty_http_client_retries_total             CounterVec   method, host
//	resty_http_client_active_requests           GaugeVec     method, host
//
// # Shared registries
//
// Multiple recorders may share one prometheus.Registerer. Registration is
// fault-tolerant (registerOrReuse): when a collector with an identical
// descriptor is already registered, the existing collector is reused instead
// of panicking, so the metrics of several clients aggregate into one set of
// series. Any other registration error degrades the affected collector to a
// silent no-op; recording never panics on the request path.
//
// # Unregistering
//
// The concrete recorder type is unexported. To release the collectors owned
// by a recorder (for example during shutdown), assert the optional interface:
//
//	if u, ok := recorder.(interface{ Unregister() }); ok {
//	    u.Unregister()
//	}
//
// Only collectors registered (owned) by that recorder instance are removed;
// reused collectors of a shared registry stay registered.
package restyprom
