package resty

// MetricsRecorder contract tests (M3-07).
//
// Assertion SSOT: docs/design/14-testing-strategy.md §3.2.9 (T-171~T-175),
// docs/design/15-integration-ecosystem.md §3.1 (the MetricsRecorder
// interface — three methods, "实现 MUST 并发安全", "nil = 禁用（零开销）",
// RecordRequest records ONE final result per complete request including all
// retries), docs/design/13-observability.md §3.3/§3.4 (label semantics:
// host = URL.Host, status_code, method).
//
// Task-card ruling applied here: the T-172/T-175 table rows still use the
// early design names RecordDuration/RecordError; per the Orchestrator ruling
// the interface follows 15-eco §3.1, where both map onto RecordRequest —
// duration is its 4th parameter and the failure path is witnessed by its
// err parameter being non-nil.
//
// T-171 zero-overhead rubric (mirrors the T-138/D-34b discipline, hardened
// for the -race context): the machine-decidable form of "指标代码路径零
// allocs" is measured in the SAME round against the SAME out-of-process
// server (D-22 — server-side allocations stay out of the measured process):
//  1. hard directional gate: allocs(recorder nil) <= allocs(no-op recorder)
//     — the disabled path never costs MORE than an engaged (zero-body)
//     recorder path; a regression allocating before/around the nil guard
//     that the recorder path does not pay fails here. Both windows share
//     the identical resty envelope, so the comparison is self-baselined
//     and race-safe (the non-race-calibrated D-23 stdlib budget would
//     drift ±1 alloc/op under -race; its authoritative carriers remain
//     BenchmarkNoHooks_Overhead and the 12-perf §1 BenchmarkNilMetrics
//     row "nil 时单个 nil 检查跳过全部埋点 → allocs/op == 0");
//  2. sanity: the no-op recorder MUST have been invoked during its window,
//     so gate 1 compares an executed metrics dispatch against the disabled
//     one instead of two dead paths;
//  3. reference (logged, NOT asserted): allocs(nil) − allocs(bare stdlib
//     GET) vs the D-23 envelope budget, for gate registration only.
//
// All failures are synthetic (roundTripperFunc) or loopback httptest
// servers; probe URLs use the RFC 2606 reserved .invalid TLD — zero
// external network.

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// metProbeURL points at the RFC 2606 reserved .invalid TLD; no dial ever
// happens because the offline tests replace the transport (same pattern as
// retry_test.go / context_test.go).
const metProbeURL = "http://met.invalid/probe"

// errMetTransport is the synthetic network failure used by the offline
// failure-path test (T-175).
var errMetTransport = errors.New("metrics: synthetic transport failure")

// metRecorder is the mock MetricsRecorder for T-172~T-175 (14-testing
// §3.2.9): it counts the three interface methods and snapshots the
// arguments of the most recent RecordRequest call. All counters are atomic
// and the snapshot is mutex-guarded, so concurrent request scenarios
// (T-173) are race-free — the interface contract itself demands
// concurrency-safe implementations (15-eco §3.1).
type metRecorder struct {
	requestCalls atomic.Int32
	retryCalls   atomic.Int32
	activePlus   atomic.Int32 // RecordActiveRequests calls with delta > 0
	activeMinus  atomic.Int32 // RecordActiveRequests calls with delta < 0
	activeSum    atomic.Int64 // running sum of all deltas (the gauge)

	mu         sync.Mutex
	lastMethod string
	lastHost   string
	lastStatus int
	lastDur    time.Duration
	lastErr    error
}

// RecordRequest counts the call and snapshots its arguments.
func (r *metRecorder) RecordRequest(method, host string, statusCode int, duration time.Duration, err error) {
	r.requestCalls.Add(1)
	r.mu.Lock()
	r.lastMethod = method
	r.lastHost = host
	r.lastStatus = statusCode
	r.lastDur = duration
	r.lastErr = err
	r.mu.Unlock()
}

// RecordRetry counts the retry event.
func (r *metRecorder) RecordRetry(method, host string, attempt int) {
	r.retryCalls.Add(1)
}

// RecordActiveRequests applies the delta to the gauge and classifies it as
// an increment (+) or decrement (−) event (15-eco §3.1 "+1/-1").
func (r *metRecorder) RecordActiveRequests(method, host string, delta int) {
	r.activeSum.Add(int64(delta))
	if delta > 0 {
		r.activePlus.Add(1)
	} else if delta < 0 {
		r.activeMinus.Add(1)
	}
}

// lastRequest returns the snapshot of the most recent RecordRequest call.
func (r *metRecorder) lastRequest() (method, host string, statusCode int, duration time.Duration, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastMethod, r.lastHost, r.lastStatus, r.lastDur, r.lastErr
}

// metNoopRecorder is a MetricsRecorder whose bodies do nothing but count
// invocations (atomic adds never allocate). It represents the cheapest
// possible engaged recorder for the T-171 zero-overhead comparison.
type metNoopRecorder struct {
	calls atomic.Int64
}

// RecordRequest counts the call and does nothing else.
func (r *metNoopRecorder) RecordRequest(method, host string, statusCode int, duration time.Duration, err error) {
	r.calls.Add(1)
}

// RecordRetry counts the call and does nothing else.
func (r *metNoopRecorder) RecordRetry(method, host string, attempt int) {
	r.calls.Add(1)
}

// RecordActiveRequests counts the call and does nothing else.
func (r *metNoopRecorder) RecordActiveRequests(method, host string, delta int) {
	r.calls.Add(1)
}

// metFault500 programs one faultServer call as a plain 500 response
// (14-testing §4.2 fault injection); own-prefix wave-local helper (G-04).
func metFault500(w http.ResponseWriter, _ *http.Request) bool {
	w.WriteHeader(http.StatusInternalServerError)
	return true
}

// metRetryOn5xx is an HK-004 predicate requesting a retry when the attempt
// produced a 5xx response.
func metRetryOn5xx(_ context.Context, _ *Request, resp *Response, _ error) bool {
	return resp != nil && resp.StatusCode() >= 500
}

// TestMetrics_RecorderNilZeroOverhead is T-171: with no MetricsRecorder set
// the metrics code path MUST be zero-allocs ("nil = 禁用（零开销）",
// 15-eco §3.1; 12-perf §1 "零 MetricsRecorder" row; T-55-lineage overhead
// gate). See the file header for the same-round AllocsPerRun rubric: the
// hard gate is the race-safe nil-vs-noop directional comparison, while the
// stdlib envelope delta is logged against the D-23 budget for reference
// (that constant was calibrated on non-race benchmark runs and drifts ±1
// alloc/op under -race instrumentation).
func TestMetrics_RecorderNilZeroOverhead(t *testing.T) {
	srvURL := trStartServerProcess(t)

	nilClient := New().SetBaseURL(srvURL) // recorder deliberately NOT set
	noop := &metNoopRecorder{}
	noopClient := New().SetBaseURL(srvURL).SetMetricsRecorder(noop)
	httpClient := &http.Client{}
	// P2-11: the resty clients pool on their own transport clones — close
	// them; the helper's global sweep covers the stdlib httpClient. Runs
	// BEFORE the child kill (LIFO).
	t.Cleanup(func() { releaseDefaultIdleConns(nilClient, noopClient) })
	pingURL := srvURL + "/ping"

	// Warm up all three paths so the pooled keep-alive connections exist
	// before the measured rounds (14-testing §5.2 rule 2).
	trWarmupGet(t, func() error {
		if _, err := nilClient.R().Get("/ping"); err != nil {
			return err
		}
		if _, err := noopClient.R().Get("/ping"); err != nil {
			return err
		}
		return benchStdlibGet(httpClient, pingURL)
	})
	noopWarmupCalls := noop.calls.Load()

	// Same-round AllocsPerRun measurement (D-23 pattern).
	const runs = 200
	var nilErr, noopErr, stdlibErr error
	allocsNil := testing.AllocsPerRun(runs, func() {
		if _, err := nilClient.R().Get("/ping"); err != nil {
			nilErr = err
		}
	})
	allocsStdlib := testing.AllocsPerRun(runs, func() {
		if err := benchStdlibGet(httpClient, pingURL); err != nil {
			stdlibErr = err
		}
	})
	allocsNoop := testing.AllocsPerRun(runs, func() {
		if _, err := noopClient.R().Get("/ping"); err != nil {
			noopErr = err
		}
	})
	require.NoError(t, nilErr, "resty nil-recorder path failed during measurement")
	require.NoError(t, stdlibErr, "stdlib baseline failed during measurement")
	require.NoError(t, noopErr, "resty noop-recorder path failed during measurement")

	t.Logf("T-171 allocs/op: stdlib=%.2f nil-recorder=%.2f noop-recorder=%.2f (runs=%d, same round)",
		allocsStdlib, allocsNil, allocsNoop, runs)

	// Gate 1 (hard, directional, race-safe): the disabled path never costs
	// more than an engaged zero-body recorder path — an allocation hidden
	// in the nil branch (label building before the guard, boxing around the
	// skip) fails here.
	assert.LessOrEqual(t, allocsNil, allocsNoop,
		"nil-recorder path MUST NOT allocate more than the noop-recorder path (T-171 零开销)")

	// Sanity: the noop window really executed the metrics dispatch (each
	// request triggers RecordActiveRequests +1/−1 and RecordRequest), so
	// gate 1 compared live paths, not two dead ones.
	assert.Greater(t, noop.calls.Load(), noopWarmupCalls+int64(runs),
		"the noop recorder MUST have been invoked during its measurement window (sanity for gate 1)")

	// Envelope reference (logged only): the D-23 budget is a non-race
	// benchmark constant; its authoritative gates are
	// BenchmarkNoHooks_Overhead and the 12-perf §1 BenchmarkNilMetrics row.
	t.Logf("T-171 envelope reference: nil − stdlib = %.2f allocs/op (D-23 budget %.0f, non-race bench gate)",
		allocsNil-allocsStdlib, benchOverheadMaxDelta)
}

// TestMetrics_RequestDuration_Recorded is T-172: after a successful request
// the recorder MUST have been called with a positive duration (the table's
// RecordDuration is the RecordRequest duration parameter per the 15-eco
// §3.1 ruling) and with the correct request labels: method, host =
// URL.Host (13-obs §3.4), status code, and a nil error.
func TestMetrics_RequestDuration_Recorded(t *testing.T) {
	srv := newTestServer(t, trDelayedOK) // delay keeps duration > 0 under coarse clocks
	rec := &metRecorder{}
	c := newTestClient(t, srv).SetMetricsRecorder(rec)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	assert.Equal(t, int32(1), rec.requestCalls.Load(),
		"one completed request MUST produce exactly one RecordRequest call (T-172)")

	method, host, status, duration, recErr := rec.lastRequest()
	assert.Greater(t, duration, time.Duration(0),
		"RecordRequest duration MUST be > 0 (T-172; %v server delay beats the clock granularity)", trPhaseDelay)
	assert.Equal(t, "GET", method, "method label MUST be the request method (13-obs §3.4)")
	assert.Equal(t, strings.TrimPrefix(srv.URL, "http://"), host,
		"host label MUST be URL.Host (13-obs §3.4)")
	assert.Equal(t, http.StatusOK, status, "status_code label MUST be the response status (13-obs §3.3)")
	assert.NoError(t, recErr, "a successful request MUST record a nil error")
}

// TestMetrics_RequestCount_IncDec is T-173: 100 concurrent requests MUST
// drive the active gauge back to zero — every +1 paired with a −1
// (15-eco §3.1 RecordActiveRequests "+1/-1"). The in-flight semaphore caps
// concurrency at 64 to keep the Windows loopback backlog away from flake
// (task-card ruling).
func TestMetrics_RequestCount_IncDec(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	rec := &metRecorder{}
	c := newTestClient(t, srv).SetMetricsRecorder(rec)

	const (
		totalRequests = 100
		maxInFlight   = 64 // task-card semaphore: prevents Windows accept-backlog flake
	)
	sem := make(chan struct{}, maxInFlight)
	var wg sync.WaitGroup
	errs := make([]error, totalRequests)
	wg.Add(totalRequests)
	for i := 0; i < totalRequests; i++ {
		go func(i int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			_, err := c.R().Get("/")
			errs[i] = err
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		require.NoErrorf(t, err, "concurrent request %d", i)
	}

	assert.Equal(t, int64(0), rec.activeSum.Load(),
		"the active gauge MUST return to zero after all requests complete (T-173)")
	assert.Equal(t, int32(totalRequests), rec.activePlus.Load(),
		"each of the %d requests MUST have incremented the gauge once (T-173 IncDec)", totalRequests)
	assert.Equal(t, int32(totalRequests), rec.activeMinus.Load(),
		"each of the %d requests MUST have decremented the gauge once (T-173 IncDec)", totalRequests)
}

// TestMetrics_RetryCount_Recorded is T-174: a request that retries twice
// before succeeding MUST produce exactly two RecordRetry calls, and still
// exactly ONE RecordRequest call — the interface records the final result
// of one complete request including all retries (15-eco §3.1).
func TestMetrics_RetryCount_Recorded(t *testing.T) {
	srv := newFaultServer(t, metFault500, metFault500) // 500, 500, then 200
	rec := &metRecorder{}
	c := newTestClient(t, srv.Server)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(2).
		AddRetryCondition(metRetryOn5xx).
		SetMetricsRecorder(rec)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode(),
		"the third attempt MUST succeed (500,500,200)")

	assert.Equal(t, int32(2), rec.retryCalls.Load(),
		"two retries MUST produce exactly two RecordRetry calls (T-174)")
	assert.Equal(t, int32(1), rec.requestCalls.Load(),
		"one logical request (incl. all retries) MUST produce exactly one RecordRequest call (15-eco §3.1)")
}

// TestMetrics_ErrorCount_Recorded is T-175 under the 15-eco §3.1 ruling
// (the table's RecordError maps onto RecordRequest): a failed request MUST
// produce exactly one RecordRequest call whose err parameter is non-nil,
// carrying the correct method/host labels. The failure is a synthetic
// transport error, so the test is fully offline (met.invalid, RFC 2606).
func TestMetrics_ErrorCount_Recorded(t *testing.T) {
	rec := &metRecorder{}
	rt := roundTripperFunc(func(_ *http.Request) (*http.Response, error) {
		return nil, errMetTransport
	})
	c := New().SetBaseURL(metProbeURL).
		SetTransport(rt).
		SetMetricsRecorder(rec)

	// On a transport failure the engine still hands back its *Response
	// envelope (rawResponse nil, error carried on the envelope — 11-api
	// §4.1 A2 nil-safe getters, T-147), so only the error is asserted here.
	_, err := c.R().Get("/probe")
	require.Error(t, err, "the synthetic transport failure MUST surface as an error")

	assert.Equal(t, int32(1), rec.requestCalls.Load(),
		"a failed request MUST still produce exactly one RecordRequest call (T-175)")

	method, host, _, _, recErr := rec.lastRequest()
	assert.Error(t, recErr, "RecordRequest err MUST be non-nil on the failure path (T-175 ruling)")
	assert.Equal(t, "GET", method, "method label MUST be correct on the failure path (T-175 含正确标签)")
	assert.Equal(t, "met.invalid", host, "host label MUST be URL.Host (13-obs §3.4; T-175 含正确标签)")
}

// metRetryHostRecorder captures the label sets of RecordRetry and
// RecordRequest so the P2-10 single-source host assertion can compare them
// (the loop resolves the host label once and reuses it for every retry
// recording point — same source as the execute entry).
type metRetryHostRecorder struct {
	mu         sync.Mutex
	retryHosts []string
	reqHost    string
}

// RecordRequest snapshots the final host label.
func (r *metRetryHostRecorder) RecordRequest(method, host string, statusCode int, duration time.Duration, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reqHost = host
}

// RecordRetry appends the retry host label.
func (r *metRetryHostRecorder) RecordRetry(method, host string, attempt int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.retryHosts = append(r.retryHosts, host)
}

// RecordActiveRequests is unused by this probe.
func (r *metRetryHostRecorder) RecordActiveRequests(method, host string, delta int) {}

// TestMetrics_RecordRetry_HostLabelSingleSource is the P2-10 pin (L5
// code-quality report P2-10): every RecordRetry of one logical request
// carries the SAME host label — resolved once per logical request inside
// executeWithRetry and reused across all scheduled retries — and the label
// matches the execute-entry RecordRequest host (one logical request, one
// label set; no per-retry recomputation drift).
func TestMetrics_RecordRetry_HostLabelSingleSource(t *testing.T) {
	srv := newFaultServer(t, metFault500, metFault500) // 500, 500, then 200
	rec := &metRetryHostRecorder{}
	c := newTestClient(t, srv.Server).SetMetricsRecorder(rec)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(2).
		AddRetryCondition(metRetryOn5xx)

	resp, err := c.R().Get("/host-label")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	rec.mu.Lock()
	defer rec.mu.Unlock()
	require.Len(t, rec.retryHosts, 2, "two scheduled retries → two RecordRetry calls (T-174)")
	assert.Equal(t, rec.retryHosts[0], rec.retryHosts[1],
		"every retry of one logical request reports the SAME host label (P2-10)")
	assert.Equal(t, rec.reqHost, rec.retryHosts[0],
		"the retry host label shares the execute-entry source (metricsHostFor)")
	assert.NotEmpty(t, rec.reqHost)
}

// metPanicRecorder is the P2-2 fixture: every method COUNTS its invocation
// and then panics, so the pinned assertions can prove both halves of the
// containment contract at once — the request converges normally (no panic
// pierces execute) and the active-requests gauge pair stays balanced (the
// +1 and the deferred -1 both ran, each through the recover guard). Atomic
// counters keep it concurrency-safe (15-eco §3.1), matching metRecorder.
type metPanicRecorder struct {
	requestCalls atomic.Int32
	retryCalls   atomic.Int32
	activePlus   atomic.Int32
	activeMinus  atomic.Int32
	activeSum    atomic.Int64
}

// RecordRequest counts the call, then panics.
func (r *metPanicRecorder) RecordRequest(method, host string, statusCode int, duration time.Duration, err error) {
	r.requestCalls.Add(1)
	panic("met-panic: RecordRequest")
}

// RecordRetry counts the call, then panics.
func (r *metPanicRecorder) RecordRetry(method, host string, attempt int) {
	r.retryCalls.Add(1)
	panic("met-panic: RecordRetry")
}

// RecordActiveRequests applies the delta to the gauge, classifies it, then
// panics — the counting happens BEFORE the panic, so the inc/dec pairing is
// observable even though every call "fails".
func (r *metPanicRecorder) RecordActiveRequests(method, host string, delta int) {
	r.activeSum.Add(int64(delta))
	if delta > 0 {
		r.activePlus.Add(1)
	} else if delta < 0 {
		r.activeMinus.Add(1)
	}
	panic("met-panic: RecordActiveRequests")
}

// TestMetrics_PanicRecorder_ContainedAndGaugeBalanced is the P2-2 pin: a
// MetricsRecorder whose every method panics (MetricsRecorder is the
// library's one exported user-code surface without a recover guard before
// this fix — hooks, codecs and retry conditions were all already guarded,
// hook spec §4.3.5). The engine MUST converge the panic at each call site:
// the request returns normally, and the +1/-1 gauge pair fires exactly once
// each — the deferred -1 runs through the guard as well, surviving even
// the RecordRequest panic that unwinds through it (the double-panic the
// unguarded form would produce). The retry subtest additionally pins the
// retry loop's RecordRetry site.
//
// Both subtests wire a covLogSink with every V-level enabled (the shared
// coverage-wave sink) so the recover path's V(1) line (logMetricsRecorderPanic)
// actually fires: the sink's Error count then pins that EVERY contained
// panic emitted its recover line, not just the first.
func TestMetrics_PanicRecorder_ContainedAndGaugeBalanced(t *testing.T) {
	t.Run("plain success path: entry gauge, final RecordRequest, deferred gauge", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		rec := &metPanicRecorder{}
		c := newTestClient(t, srv).SetMetricsRecorder(rec)
		sink := &covLogSink{enabledFn: func(int) bool { return true }}
		c.SetLogger(logr.New(sink))

		var resp *Response
		var err error
		require.NotPanics(t, func() { resp, err = c.R().Get("/") },
			"P2-2: a panicking recorder MUST be recovered at the call site, never pierce execute (§4.3.5)")
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Equal(t, http.StatusOK, resp.StatusCode())

		assert.Equal(t, int32(1), rec.requestCalls.Load(),
			"the final-exit RecordRequest site is still reached (and its panic contained)")
		assert.Equal(t, int32(0), rec.retryCalls.Load(), "no retries on this path")
		assert.Equal(t, int32(1), rec.activePlus.Load(), "the +1 gauge leg fired once")
		assert.Equal(t, int32(1), rec.activeMinus.Load(),
			"the deferred -1 gauge leg fired once — through the guard, surviving the RecordRequest panic unwinding through it")
		assert.Equal(t, int64(0), rec.activeSum.Load(),
			"the active gauge returns to zero even under a panicking recorder (T-173 pairing)")
		assert.Equal(t, 3, sink.errorCount(),
			"each of the three contained panics (+1 gauge, RecordRequest, deferred -1) MUST emit its V(1) recover line (logMetricsRecorderPanic)")
	})

	t.Run("retry path: the loop's RecordRetry site", func(t *testing.T) {
		srv := newFaultServer(t, metFault500) // 500, then 200
		rec := &metPanicRecorder{}
		c := newTestClient(t, srv.Server).SetMetricsRecorder(rec)
		sink := &covLogSink{enabledFn: func(int) bool { return true }}
		c.SetLogger(logr.New(sink))
		c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
			SetRetryCount(1).
			AddRetryCondition(metRetryOn5xx)

		var resp *Response
		var err error
		require.NotPanics(t, func() { resp, err = c.R().Get("/retry-panic") },
			"P2-2: a panicking recorder MUST be recovered inside the retry loop as well")
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode())

		assert.Equal(t, int32(1), rec.retryCalls.Load(),
			"one scheduled retry → one (contained) RecordRetry call (T-174 anchor)")
		assert.Equal(t, int32(1), rec.requestCalls.Load())
		assert.Equal(t, int32(1), rec.activePlus.Load())
		assert.Equal(t, int32(1), rec.activeMinus.Load())
		assert.Equal(t, int64(0), rec.activeSum.Load(), "gauge pairing holds across the retrying request")
		assert.Equal(t, 4, sink.errorCount(),
			"each of the four contained panics (+1 gauge, RecordRetry, RecordRequest, deferred -1) MUST emit its V(1) recover line (logMetricsRecorderPanic)")
	})
}
