package resty

// Hook point type-contract tests (M2-09).
//
// Assertion SSOT: hook spec §9.1 contract table — this file covers the
// per-hook-point type contracts within T-01~T-14: the HK-004
// RetryConditionFunc semantics (T-07 OR reduction, T-08 early-exit, T-09
// retry-count cap, T-14 panic-treated-as-false), the HK-005 RetryHook
// attempt semantics (T-10) and the HK-001 RequestHook per-attempt contract
// (T-11).
//
// Split with hook_engine_test.go (same task): the dispatch-engine behavior
// of the same table rows — ordering invariants (T-01~T-03), pipeline
// short-circuit (T-04/T-05), event-void flow neutrality (T-06) and panic
// recovery (T-12/T-13) — lives there; registration API details (T-15~T-18,
// plugin/nil-hook semantics) belong to M2-10.
//
// Backoff note: retry tests install FixedBackoff(time.Millisecond) so the
// real backoff waits stay minimal while remaining real sleeps
// (14-testing §4.3: "time.Sleep（退避）: 真实（最小间隔 1ms）"). All hook
// counters touched only from hook bodies are plain values: the engine
// dispatches the hooks of one request serially on the caller's goroutine
// (hook spec §5.1.1), and Do() joining that goroutine establishes the
// happens-before for the assertions.

import (
	"context"
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hook9ReleaseIdleConns sweeps the GLOBAL http.DefaultTransport idle pool so
// the package-wide goleak guard (leak_test.go) sees no leftover transport
// goroutines from stdlib/fallback transports. P2-11 note: a default New()
// client dispatches through its OWN private transport clone — that pool is
// released via newTestClient's t.Cleanup(c.Close) or an explicit Close in the
// test body. Wave-local helper of the M2-09 test files.
func hook9ReleaseIdleConns() {
	http.DefaultTransport.(*http.Transport).CloseIdleConnections()
}

// hook9Fault500 programs one faultServer call as a plain 500 response
// (14-testing §4.2 fault injection).
func hook9Fault500(w http.ResponseWriter, _ *http.Request) bool {
	w.WriteHeader(http.StatusInternalServerError)
	return true
}

// hook9RetryOn5xx is an HK-004 predicate that asks for a retry when the
// attempt produced a 5xx response.
func hook9RetryOn5xx(_ context.Context, _ *Request, resp *Response, _ error) bool {
	return resp != nil && resp.StatusCode() >= 500
}

// hook9Attempts returns the number of requests a faultServer has served so
// far (its per-call counter under its own mutex).
func hook9Attempts(t *testing.T, srv *faultServer) int {
	t.Helper()
	srv.mu.Lock()
	defer srv.mu.Unlock()
	return srv.callIdx
}

// TestRetryCondition_ORSemantics is T-07: three HK-004 predicates returning
// false, false, true MUST OR-reduce to a retry (hook spec §2.0.3, §4.1.1
// HK-004 "归约规则: 多个 Hook 之间 OR"). The first server call answers 500
// and every later call 200, so exactly the third predicate can ask for the
// one retry that the successful second attempt proves.
func TestRetryCondition_ORSemantics(t *testing.T) {
	srv := newFaultServer(t, hook9Fault500)

	c1Calls, c2Calls, c3Calls := 0, 0, 0
	c := newTestClient(t, srv.Server)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(1).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			c1Calls++
			return false
		}).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			c2Calls++
			return false
		}).
		AddRetryCondition(func(_ context.Context, _ *Request, resp *Response, _ error) bool {
			c3Calls++
			return resp != nil && resp.StatusCode() >= 500
		})
	t.Cleanup(hook9ReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode(), "the retry MUST have happened and succeeded")

	// The faultServer counter proves the retry: call 1 was the 500 fault,
	// call 2 the default 200.
	assert.Equal(t, 2, hook9Attempts(t, srv), "exactly two attempts: OR(false,false,true) retried once")

	// No early-exit before the true: all three predicates ran on both rounds.
	assert.Equal(t, 2, c1Calls)
	assert.Equal(t, 2, c2Calls)
	assert.Equal(t, 2, c3Calls)
}

// TestRetryCondition_EarlyExit is T-08: when the first predicate returns
// true the engine MAY skip the rest — with the default
// (retryConditionExhaustive == false) it early-exits, asserted with counters
// as "at most executed up to the first true" (hook spec §3.1.1 strategy,
// §6.3.1 HK-004, §6.4.2a).
func TestRetryCondition_EarlyExit(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	firstCalls, secondCalls, thirdCalls := 0, 0, 0
	c := newTestClient(t, srv)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(1).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			firstCalls++
			return true
		}).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			secondCalls++
			return false
		}).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			thirdCalls++
			return false
		})
	t.Cleanup(hook9ReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)

	// Two attempts (200 responses, no errorOnNon2xx: exhausting the budget
	// with a nil error keeps err nil) prove the first predicate drove the
	// retry.
	assert.Equal(t, int32(2), hits.Load())
	assert.Equal(t, 2, firstCalls, "the first predicate ran once per attempt")
	assert.Zero(t, secondCalls, "early-exit: predicates after the first true MUST NOT run")
	assert.Zero(t, thirdCalls, "early-exit: predicates after the first true MUST NOT run")
}

// TestRetryCondition_RespectsRetryCount is T-09: an always-true HK-004 with
// RetryCount=2 MUST produce exactly 3 attempts (1 + 2) — the budget caps the
// OR reduction (hook spec §4.1.1 HK-004 "上限: 即使返回 true，也 MUST 受
// RetryCount 与 ctx deadline 约束"). The faults make the first two calls 500
// and the third 200.
func TestRetryCondition_RespectsRetryCount(t *testing.T) {
	srv := newFaultServer(t, hook9Fault500, hook9Fault500)

	condCalls := 0
	c := newTestClient(t, srv.Server)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(2).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			condCalls++
			return true
		})
	t.Cleanup(hook9ReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err, "the third attempt succeeded (200) and the exhausted budget keeps err nil")
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode())

	assert.Equal(t, 3, hook9Attempts(t, srv), "actual attempts MUST == 3 (1 initial + 2 retries)")
	assert.Equal(t, 3, condCalls, "HK-004 is evaluated once per attempt")
}

// TestOnRetry_AttemptSemantics is T-10: two retries MUST call HK-005 twice
// with attempt values 1 then 2 — attempt is the number of completed attempts
// (1 before the first retry; hook spec §4.1.1 HK-005 "attempt 语义约定").
func TestOnRetry_AttemptSemantics(t *testing.T) {
	srv := newFaultServer(t, hook9Fault500, hook9Fault500)

	// The HK-005 attempt argument travels through hookCall.Attempt: the
	// frozen 14-testing §4.4 record signature has no attempt parameter, so
	// the entries are appended directly under the recorder mutex (serial
	// same-goroutine dispatch, hook spec §5.1.1).
	var hr hookRecorder
	appendRetry := func(attempt int) {
		hr.mu.Lock()
		defer hr.mu.Unlock()
		hr.calls = append(hr.calls, hookCall{HookID: HookIDOnRetry, Level: "client", Index: 0, Attempt: attempt})
	}

	c := newTestClient(t, srv.Server)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(2).
		AddRetryCondition(hook9RetryOn5xx).
		OnRetry(func(_ context.Context, _ *Request, _ *Response, _ error, attempt int) {
			appendRetry(attempt)
		})
	t.Cleanup(hook9ReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err, "500,500,200: the third attempt succeeds")
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, 3, hook9Attempts(t, srv))

	hr.mu.Lock()
	defer hr.mu.Unlock()
	require.Len(t, hr.calls, 2, "HK-005 fired once per retry (2 retries)")
	assert.Equal(t, hookCall{HookID: HookIDOnRetry, Level: "client", Index: 0, Attempt: 1}, hr.calls[0])
	assert.Equal(t, hookCall{HookID: HookIDOnRetry, Level: "client", Index: 0, Attempt: 2}, hr.calls[1])
}

// TestBeforeRequest_IdempotencyRequired_RunsPerAttempt is T-11: HK-001 sits
// inside the retry loop and is called on every attempt (3 attempts → 3
// calls); cumulative mutations (AddHeader) are observable across attempts —
// a documented property, not a failure criterion (hook spec §4.1.1 HK-001
// "幂等性: 不要求", §6.4.4 "重试轮次间的 Hook 修改累积", T-11 assertion
// text "记录在文档，非断言失败").
func TestBeforeRequest_IdempotencyRequired_RunsPerAttempt(t *testing.T) {
	srv := newFaultServer(t, hook9Fault500, hook9Fault500)

	var hk001Calls atomic.Int32
	var wireValueCounts []string // per-attempt X-Cumulative value counts (documentation)
	c := newTestClient(t, srv.Server)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(2).
		AddRetryCondition(hook9RetryOn5xx).
		OnBeforeRequest(func(_ context.Context, req *Request) error {
			n := hk001Calls.Add(1)
			// Cumulative mutation: AddHeader appends to r.header and the
			// header merge re-runs per attempt, so the wire header
			// accumulates across attempts.
			req.AddHeader("X-Cumulative", strconv.Itoa(int(n)))
			wireValueCounts = append(wireValueCounts, strconv.Itoa(len(req.header.Values("X-Cumulative"))))
			return nil
		})
	t.Cleanup(hook9ReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode())

	assert.Equal(t, 3, hook9Attempts(t, srv), "HK-004 (5xx) + RetryCount=2 → 3 attempts")
	assert.Equal(t, int32(3), hk001Calls.Load(), "HK-001 MUST run on every attempt (retry-loop inner side)")

	// Documented accumulation (T-11: "记录在文档，非断言失败"): the growing
	// X-Cumulative value count is logged for the record; a change in the
	// accumulation shape is NOT a failure of this contract case.
	t.Logf("T-11 documented per-attempt X-Cumulative value counts: %v", wireValueCounts)
}

// TestPanicRecovery_RetryConditionTreatedAsFalse is T-14: a panicking HK-004
// predicate counts as false (conservative: a broken decision hook MUST NOT
// cause endless retries) and, with every other predicate also false, the
// request MUST NOT be retried; the raw recovered value is reported through
// HK-006 (hook spec §4.1.1 HK-004 "Panic: recover → 该条件视为 false + 触发
// HK-006").
func TestPanicRecovery_RetryConditionTreatedAsFalse(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	var panicCalls atomic.Int32
	var recoveredVal atomic.Value // stores the raw recover() value ("cond-boom")
	secondCondCalls := 0

	c := newTestClient(t, srv)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(2).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			panic("cond-boom")
		}).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			secondCondCalls++
			return false
		}).
		OnPanic(func(_ context.Context, _ *Request, recovered any) {
			panicCalls.Add(1)
			recoveredVal.Store(recovered)
		})
	t.Cleanup(hook9ReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err, "the predicate panic MUST NOT surface as a request error")
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode())

	assert.Equal(t, int32(1), hits.Load(), "panic→false + remaining false → MUST NOT retry")
	assert.Equal(t, 1, secondCondCalls, "the OR evaluation continues with the remaining predicates")
	assert.Equal(t, int32(1), panicCalls.Load(), "HK-006 MUST be triggered once")
	assert.Equal(t, "cond-boom", recoveredVal.Load(), "HK-006 receives the raw recover() value unwrapped")
}
