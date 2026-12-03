package resty

import (
	"fmt"
	"time"

	"github.com/go-logr/logr"
)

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
// Panic contract (P2-2): the engine invokes every method behind a recover
// guard (the safeRecord* helpers in this file), so a panicking implementation
// is caught and logged instead of breaking the caller's request goroutine —
// the panicked recording is dropped, not retried. Implementations SHOULD
// still avoid panicking; the guard is a containment boundary, not a license.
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

// === MetricsRecorder panic containment (P2-2) ===
//
// MetricsRecorder is the library's one exported user-code surface whose
// engine call sites had NO recover guard: every hook family runs behind the
// safeCallXxx frames (hook_engine.go), codecs behind safeCallEncoder /
// safeDecodeBody, HK-004 conditions behind callRetryConditionGuarded and the
// multipart writer goroutine behind its own recover — a third-party recorder
// panicking in any of the three engine call sites below used to pierce
// execute and kill the caller's goroutine, violating the library-wide
// panic-convergence contract (hook spec §4.3.5). The helpers close that gap
// with the same layered-frame pattern: an open-coded deferred recover around
// one pass-through call, and nothing else.
//
// Hot-path shape (12-perf §4.4): the parameters are passed directly —
// recorder, logger and scalars, never a closure (a closure argument would
// escape and allocate). The open-coded defer costs no allocation on either
// path (verified via -gcflags=-m); the no-recorder configuration never
// reaches these frames at all — every call site nil-checks first (T-171),
// so the B1/B3 zero-observer budgets are untouched.
//
// Gauge consistency across a panicking recorder (the middleware.go wiring
// is the argument's subject): the +1 delta call runs BEFORE the -1 defer is
// registered, so a +1 panic leaves no dangling decrement — the +1/-1 pair
// can never diverge even though the increment itself never completed. Once
// the -1 defer IS registered, a later RecordRequest panic unwinds through
// it, which is exactly why the decrement call goes through
// safeRecordActiveDelta as well: the guard absorbs the same recorder's
// panic a second time. An unguarded -1 would panic a defer that is already
// running during another panic's unwind — the runtime then discards both
// panics and kills the process, the double-panic these guards prevent.

// logMetricsRecorderPanic emits the one V(1) line of the metrics recover
// path (P2-2; logHookPanic's style — the recovered value travels inside the
// err argument, the message stays a literal constant, field names per the
// 13-obs §2.3 whitelist). Cold path by definition: reached only after a
// recorder panic was recovered.
func logMetricsRecorderPanic(logger logr.Logger, method, host string, recovered any) {
	if v1 := logger.V(1); v1.Enabled() {
		v1.Error(fmt.Errorf("resty: metrics recorder panic: %v", recovered),
			"resty: metrics recorder panic recovered",
			"method", method,
			"host", host)
	}
}

// safeRecordActiveDelta invokes one RecordActiveRequests call behind the
// engine recover guard (P2-2). It runs on the per-request hot path (the
// gauge +1/-1 pair, recorder-gated): parameters are passed directly and the
// deferred recover is open-coded, so the normal path allocates nothing.
func safeRecordActiveDelta(rec MetricsRecorder, logger logr.Logger, method, host string, delta int) {
	defer func() {
		if p := recover(); p != nil {
			logMetricsRecorderPanic(logger, method, host, p)
		}
	}()
	rec.RecordActiveRequests(method, host, delta)
}

// safeRecordRequest invokes one RecordRequest call behind the engine
// recover guard (P2-2). Once per logical request at execute's final exit;
// same zero-allocation shape as safeRecordActiveDelta.
func safeRecordRequest(rec MetricsRecorder, logger logr.Logger, method, host string, statusCode int, duration time.Duration, err error) {
	defer func() {
		if p := recover(); p != nil {
			logMetricsRecorderPanic(logger, method, host, p)
		}
	}()
	rec.RecordRequest(method, host, statusCode, duration, err)
}

// safeRecordRetry invokes one RecordRetry call behind the engine recover
// guard (P2-2). Once per scheduled retry inside the retry loop; same
// zero-allocation shape as safeRecordActiveDelta.
func safeRecordRetry(rec MetricsRecorder, logger logr.Logger, method, host string, attempt int) {
	defer func() {
		if p := recover(); p != nil {
			logMetricsRecorderPanic(logger, method, host, p)
		}
	}()
	rec.RecordRetry(method, host, attempt)
}
