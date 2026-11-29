package restyprom_test

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/shengyanli1982/resty/restycontrib/restyprom"
)

// ExampleNewRecorder shows the basic setup: create a recorder bound to a
// Prometheus registry, then record request lifecycle events. In production
// the resty client calls these methods automatically once the recorder is
// injected via Client.SetMetricsRecorder.
func ExampleNewRecorder() {
	registry := prometheus.NewRegistry()

	recorder := restyprom.NewRecorder(registry,
		restyprom.WithNamespace("myapp"),
		restyprom.WithConstLabels(prometheus.Labels{"service": "user-svc"}),
	)

	recorder.RecordActiveRequests("GET", "api.example.com", 1)
	recorder.RecordRequest("GET", "api.example.com", 200, 150*time.Millisecond, nil)
	recorder.RecordActiveRequests("GET", "api.example.com", -1)

	// Optionally release the collectors owned by this recorder during
	// shutdown. The concrete recorder type is unexported, so assert the
	// optional interface.
	if u, ok := recorder.(interface{ Unregister() }); ok {
		u.Unregister()
	}
	// Output:
}

// ExampleNewRecorder_sharedRegistry shows that two recorders can share one
// registry: the second recorder reuses the collectors registered by the
// first instead of failing with a duplicate registration error, so both
// clients aggregate into the same time series.
func ExampleNewRecorder_sharedRegistry() {
	registry := prometheus.NewRegistry()

	first := restyprom.NewRecorder(registry)
	second := restyprom.NewRecorder(registry) // No panic: collectors are reused.

	first.RecordRequest("GET", "api.example.com", 200, 100*time.Millisecond, nil)
	second.RecordRequest("GET", "api.example.com", 200, 200*time.Millisecond, nil)
	// Output:
}
