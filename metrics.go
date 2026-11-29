package resty

import "time"

// MetricsRecorder defines the metrics collection contract of the HTTP client
// (15-eco §3.1, CFG-001). The core package keeps zero dependency on
// prometheus: concrete implementations (for example the restyprom sub-package
// backed by a prometheus.Registerer) are injected via
// Client.SetMetricsRecorder, so interface injection wins over concrete types
// (15-eco §1 I3).
//
// Implementations MUST be concurrency-safe: the engine calls these methods
// from arbitrary request goroutines.
//
// A nil recorder means metrics are disabled. The wiring side nil-checks the
// recorder before every call, so the disabled path stays zero-overhead
// (CFG-001); this declaration itself introduces no hot-path cost.
type MetricsRecorder interface {
	// RecordRequest records the final result of one complete request,
	// including all of its retries.
	RecordRequest(method, host string, statusCode int, duration time.Duration, err error)
	// RecordRetry records a single retry event.
	RecordRetry(method, host string, attempt int)
	// RecordActiveRequests applies a delta (+1/-1) to the active request
	// count.
	RecordActiveRequests(method, host string, delta int)
}
