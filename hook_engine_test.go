package resty

// Hook dispatch engine tests (M2-09).
//
// Assertion SSOT: hook spec §9.1 contract table (T-01~T-06, T-12, T-13,
// T-19, T-59, T-60) and §9.1.2 category 1 (T-61~T-67), plus the normative
// engine rules they reference: ordering invariants (§6.3.1/§6.3.2), the
// SetReverseResponseHooks escape switch (§6.4.2a), pipeline short-circuit
// and event void semantics (§3.1.1, §4.3.3), panic recovery into
// *HookError{Panicked:true} + HK-006 (§4.1.1, B.8), segmented iteration
// with logical global Index (§5.3.1, T-60) and the zero-hook / zero-alloc
// dispatch fast paths (§5.3.1, §5.5.2/§5.5.3, §4.4).
//
// Split with hook_test.go (same task): per-hook-point type contracts
// (T-07~T-11, T-14) live there; registration API details (T-15~T-18,
// T-23~T-25) belong to M2-10.
//
// The end-to-end zero-hook vs stdlib allocs delta of a full Do() (T-19
// "相对基线差值") is pinned by the benchmark pair BenchmarkNoHooks_Get /
// BenchmarkStdlibBaseline_Get (12-perf §4.1); TestZeroHookZeroAlloc below
// pins the engine-side MUST the task defines as the R2/B6 signal: every
// dispatch entry point with empty hook slices allocates exactly zero.

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// No-op hook functions for the allocation checks (T-59): named package-level
// functions keep the dispatch path free of closure captures so the measured
// allocations are the engine's, not the test's.

func hook9NoopRequestHook(context.Context, *Request) error         { return nil }
func hook9NoopRawRequestHook(context.Context, *http.Request) error { return nil }
func hook9NoopResponseHook(context.Context, *Request, *Response) error {
	return nil
}
func hook9NoopAfterDecodeHook(context.Context, *Request, *Response, any, error) {}
func hook9NoopErrorHook(context.Context, *Request, *Response, error)            {}
func hook9NoopRetryHook(context.Context, *Request, *Response, error, int)       {}
func hook9NoopPanicHook(context.Context, *Request, any)                         {}
func hook9FalseCondition(context.Context, *Request, *Response, error) bool      { return false }

// hook9RemoteLog records the server-observed RemoteAddr of every hit, used
// by T-62/T-67 to prove connection reuse (the response body was drained and
// closed, so the keep-alive connection stayed healthy).
type hook9RemoteLog struct {
	mu      sync.Mutex
	remotes []string
}

func (l *hook9RemoteLog) add(remote string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.remotes = append(l.remotes, remote)
}

func (l *hook9RemoteLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.remotes...)
}

// TestHookOrder_BeforeRequest_RegistrationOrder is T-01: registering
// C1,C2 (Client level) and R1,R2 (Request level), the HK-001 execution order
// MUST be C1,C2,R1,R2 — forward registration order, Client segment before
// Request segment (hook spec §6.3.1, §6.3.2).
func TestHookOrder_BeforeRequest_RegistrationOrder(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	var hr hookRecorder
	rec := func(hookID, level string, index int) RequestHook {
		return func(context.Context, *Request) error {
			hr.record(hookID, level, index)
			return nil
		}
	}

	c := newTestClient(t, srv)
	c.OnBeforeRequest(rec(HookIDOnBeforeRequest, "client", 0))
	c.OnBeforeRequest(rec(HookIDOnBeforeRequest, "client", 1))
	t.Cleanup(hook9ReleaseIdleConns)

	r := c.R()
	r.OnBeforeRequest(rec(HookIDOnBeforeRequest, "request", 0))
	r.OnBeforeRequest(rec(HookIDOnBeforeRequest, "request", 1))

	_, err := r.Get("/")
	require.NoError(t, err)

	assert.Equal(t, []string{
		"HK-001/client/0",
		"HK-001/client/1",
		"HK-001/request/0",
		"HK-001/request/1",
	}, hr.order(), "HK-001 runs in registration order, Client segment first (§6.3.2)")
}

// TestHookOrder_AfterResponse_ReverseOrder is T-02: registering C1,C2,R1,R2
// the HK-002 execution order MUST be R2,R1,C2,C1 (reverse registration
// order, Request segment exiting first — onion symmetry, hook spec §6.3.1,
// §6.3.2). Subtests pin the SetReverseResponseHooks(false) escape switch
// (§6.4.2a: post-hooks HK-002/HK-011 flip to forward order) for both
// post-hook points.
func TestHookOrder_AfterResponse_ReverseOrder(t *testing.T) {
	// recResponse builds a recording HK-002 hook.
	recResponse := func(hr *hookRecorder, level string, index int) ResponseHook {
		return func(context.Context, *Request, *Response) error {
			hr.record(HookIDOnAfterResponse, level, index)
			return nil
		}
	}
	// recDecode builds a recording HK-011 hook.
	recDecode := func(hr *hookRecorder, level string, index int) AfterDecodeHook {
		return func(context.Context, *Request, *Response, any, error) {
			hr.record(HookIDOnAfterDecode, level, index)
		}
	}

	t.Run("HK-002 default reverse", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		var hr hookRecorder
		c := newTestClient(t, srv)
		c.OnAfterResponse(recResponse(&hr, "client", 0))
		c.OnAfterResponse(recResponse(&hr, "client", 1))
		t.Cleanup(hook9ReleaseIdleConns)

		r := c.R()
		r.OnAfterResponse(recResponse(&hr, "request", 0))
		r.OnAfterResponse(recResponse(&hr, "request", 1))
		_, err := r.Get("/")
		require.NoError(t, err)

		assert.Equal(t, []string{
			"HK-002/request/1",
			"HK-002/request/0",
			"HK-002/client/1",
			"HK-002/client/0",
		}, hr.order(), "reverse order R2,R1,C2,C1 (§6.3.2)")
	})

	t.Run("HK-002 SetReverseResponseHooks(false)", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		var hr hookRecorder
		c := newTestClient(t, srv)
		c.SetReverseResponseHooks(false).
			OnAfterResponse(recResponse(&hr, "client", 0)).
			OnAfterResponse(recResponse(&hr, "client", 1))
		t.Cleanup(hook9ReleaseIdleConns)

		r := c.R()
		r.OnAfterResponse(recResponse(&hr, "request", 0))
		r.OnAfterResponse(recResponse(&hr, "request", 1))
		_, err := r.Get("/")
		require.NoError(t, err)

		assert.Equal(t, []string{
			"HK-002/client/0",
			"HK-002/client/1",
			"HK-002/request/0",
			"HK-002/request/1",
		}, hr.order(), "escape switch flips HK-002 to forward registration order (§6.4.2a)")
	})

	t.Run("HK-011 default reverse", func(t *testing.T) {
		srv := newTestServer(t, echoHandler(t))
		var hr hookRecorder
		c := newTestClient(t, srv)
		c.OnAfterDecode(recDecode(&hr, "client", 0))
		c.OnAfterDecode(recDecode(&hr, "client", 1))
		t.Cleanup(hook9ReleaseIdleConns)

		var out map[string]any
		r := c.R()
		r.SetResult(&out)
		r.OnAfterDecode(recDecode(&hr, "request", 0))
		r.OnAfterDecode(recDecode(&hr, "request", 1))
		_, err := r.Get("/")
		require.NoError(t, err)

		assert.Equal(t, []string{
			"HK-011/request/1",
			"HK-011/request/0",
			"HK-011/client/1",
			"HK-011/client/0",
		}, hr.order(), "HK-011 shares the HK-002 reverse dispatch (§6.3.1, appendix B.16)")
	})

	t.Run("HK-011 SetReverseResponseHooks(false)", func(t *testing.T) {
		srv := newTestServer(t, echoHandler(t))
		var hr hookRecorder
		c := newTestClient(t, srv)
		c.SetReverseResponseHooks(false).
			OnAfterDecode(recDecode(&hr, "client", 0)).
			OnAfterDecode(recDecode(&hr, "client", 1))
		t.Cleanup(hook9ReleaseIdleConns)

		var out map[string]any
		r := c.R()
		r.SetResult(&out)
		r.OnAfterDecode(recDecode(&hr, "request", 0))
		r.OnAfterDecode(recDecode(&hr, "request", 1))
		_, err := r.Get("/")
		require.NoError(t, err)

		assert.Equal(t, []string{
			"HK-011/client/0",
			"HK-011/client/1",
			"HK-011/request/0",
			"HK-011/request/1",
		}, hr.order(), "escape switch flips HK-011 to forward registration order (§6.4.2a)")
	})
}

// TestHookOnionSymmetry is T-03: with C1,C2 registered at the Client level
// and R1,R2 at the Request level for both HK-001 and HK-002, the two
// execution orders MUST be strictly symmetric — HK-001: C1,C2,R1,R2 then
// HK-002: R2,R1,C2,C1 (last in, first out; hook spec §6.3.2 "洋葱对称性").
func TestHookOnionSymmetry(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	var hr hookRecorder
	pre := func(level string, index int) RequestHook {
		return func(context.Context, *Request) error {
			hr.record(HookIDOnBeforeRequest, level, index)
			return nil
		}
	}
	post := func(level string, index int) ResponseHook {
		return func(context.Context, *Request, *Response) error {
			hr.record(HookIDOnAfterResponse, level, index)
			return nil
		}
	}

	c := newTestClient(t, srv)
	c.OnBeforeRequest(pre("client", 0)).OnBeforeRequest(pre("client", 1))
	c.OnAfterResponse(post("client", 0)).OnAfterResponse(post("client", 1))
	t.Cleanup(hook9ReleaseIdleConns)

	r := c.R()
	r.OnBeforeRequest(pre("request", 0)).OnBeforeRequest(pre("request", 1))
	r.OnAfterResponse(post("request", 0)).OnAfterResponse(post("request", 1))
	_, err := r.Get("/")
	require.NoError(t, err)

	assert.Equal(t, []string{
		"HK-001/client/0",
		"HK-001/client/1",
		"HK-001/request/0",
		"HK-001/request/1",
		"HK-002/request/1",
		"HK-002/request/0",
		"HK-002/client/1",
		"HK-002/client/0",
	}, hr.order(), "HK-002 order is the exact reverse of HK-001 order (onion symmetry)")
}

// TestPipelineShortCircuit_BeforeRequest is T-04: HK-001[1] returning an
// error MUST stop the chain — HK-001[2] does not run, the request is not
// sent, HK-003 fires exactly once, HK-002 never fires, and the returned
// error errors.As-matches *HookError{HookID:"HK-001", Index:1}
// (hook spec §3.1.1 pipeline, §4.3.3, §4.3.4).
func TestPipelineShortCircuit_BeforeRequest(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	errBoom := errors.New("t04-boom")
	var hr hookRecorder
	c := newTestClient(t, srv)
	c.OnBeforeRequest(func(context.Context, *Request) error {
		hr.record(HookIDOnBeforeRequest, "client", 0)
		return nil
	})
	c.OnBeforeRequest(func(context.Context, *Request) error {
		hr.record(HookIDOnBeforeRequest, "client", 1)
		return errBoom
	})
	c.OnBeforeRequest(func(context.Context, *Request) error {
		hr.record(HookIDOnBeforeRequest, "client", 2)
		return nil
	})
	c.OnAfterResponse(func(context.Context, *Request, *Response) error {
		hr.record(HookIDOnAfterResponse, "client", 0)
		return nil
	})
	c.OnError(func(context.Context, *Request, *Response, error) {
		hr.record(HookIDOnError, "client", 0)
	})
	t.Cleanup(hook9ReleaseIdleConns)

	_, err := c.R().Get("/")
	require.Error(t, err)

	var hookErr *HookError
	require.True(t, errors.As(err, &hookErr), "the short-circuit error MUST be a *HookError")
	assert.Equal(t, "HK-001", hookErr.HookID)
	assert.Equal(t, 1, hookErr.Index)
	assert.False(t, hookErr.Panicked)

	assert.Equal(t, int32(0), hits.Load(), "the request MUST NOT have been sent")
	assert.Equal(t, []string{
		"HK-001/client/0",
		"HK-001/client/1",
		"HK-003/client/0",
	}, hr.order(), "HK-001[2] skipped, HK-002 skipped, HK-003 fired exactly once")
}

// TestPipelineShortCircuit_AfterResponse is T-05: an HK-002 hook returning
// an error short-circuits after the response arrived — HK-003 MUST receive a
// non-nil resp and the returned error errors.As-matches
// *HookError{HookID:"HK-002"} (hook spec §4.3.3).
func TestPipelineShortCircuit_AfterResponse(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	errBoom := errors.New("t05-boom")
	var onErrorResp *Response
	var onErrorCount int
	c := newTestClient(t, srv)
	c.OnAfterResponse(func(context.Context, *Request, *Response) error {
		return errBoom
	})
	c.OnError(func(_ context.Context, _ *Request, resp *Response, _ error) {
		onErrorCount++
		onErrorResp = resp
	})
	t.Cleanup(hook9ReleaseIdleConns)

	_, err := c.R().Get("/")
	require.Error(t, err)

	var hookErr *HookError
	require.True(t, errors.As(err, &hookErr))
	assert.Equal(t, "HK-002", hookErr.HookID)
	assert.Equal(t, 0, hookErr.Index)
	assert.False(t, hookErr.Panicked)

	assert.Equal(t, int32(1), hits.Load(), "the request itself was sent and answered")
	require.Equal(t, 1, onErrorCount, "HK-003 fired exactly once")
	assert.NotNil(t, onErrorResp, "HK-003 MUST receive the non-nil resp on an HK-002 short-circuit")
}

// TestEventHookVoid_NoFlowImpact is T-06: panics inside the event-style void
// hooks HK-003/HK-005/HK-006 MUST NOT change the Do() return value — the
// same scenario run with and without panicking event hooks MUST produce
// identical results (hook spec §3.1.1 event, §4.3.3). The supplementary
// HK-011 subtest pins the same void guarantee for the fourth event hook
// (hook spec §4.1.1 HK-011: "MUST NOT 改变解码结果或最终返回值").
func TestEventHookVoid_NoFlowImpact(t *testing.T) {
	// run executes the shared scenario: a 500-only server, errorOnNon2xx,
	// one retry with an always-true condition — so HK-005 fires between the
	// attempts and HK-003 fires on the final error. Per hook spec §5.1.2 the
	// errorOnNon2xx status error is built once in execute's tail AFTER the
	// retry loop exits (step 14a, P1-2), so the final error is the status
	// error (not a per-attempt or exhaustion-wrapped error).
	run := func(t *testing.T, withPanickingEventHooks bool) (string, int, int32) {
		t.Helper()
		var hits atomic.Int32
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		})
		c := newTestClient(t, srv)
		c.SetErrorOnNon2xx(true).
			SetRetryCount(1).
			SetBackoffFunc(FixedBackoff(time.Millisecond)).
			AddRetryCondition(func(context.Context, *Request, *Response, error) bool { return true })
		if withPanickingEventHooks {
			c.OnRetry(func(context.Context, *Request, *Response, error, int) { panic("t06-retry-boom") })
			c.OnError(func(context.Context, *Request, *Response, error) { panic("t06-error-boom") })
			c.OnPanic(func(context.Context, *Request, any) { panic("t06-panic-boom") })
		}
		t.Cleanup(hook9ReleaseIdleConns)

		resp, err := c.R().Get("/")
		require.NotNil(t, resp)
		errText := "<nil>"
		if err != nil {
			errText = err.Error()
		}
		return errText, resp.StatusCode(), hits.Load()
	}

	ctrlErr, ctrlStatus, ctrlHits := run(t, false)
	testErr, testStatus, testHits := run(t, true)

	assert.Equal(t, ctrlErr, testErr, "panicking void event hooks MUST NOT change the Do() error")
	assert.Equal(t, ctrlStatus, testStatus, "panicking void event hooks MUST NOT change the response")
	assert.Equal(t, ctrlHits, testHits)
	assert.Equal(t, 500, ctrlStatus)
	assert.Equal(t, int32(2), ctrlHits, "sanity: the control run spent the budget (1 attempt + 1 retry)")
	// P1-2 (spec basis: hook spec §5.1.2 step 14a): with errorOnNon2xx the
	// final error is the status error built post-loop, NOT the loop's
	// ErrRetryExhausted wrap (the loop returned a nil engine error for the
	// non-2xx response, so there was nothing to wrap).
	assert.Contains(t, ctrlErr, "unexpected response status",
		"sanity: the control run surfaced the post-loop errorOnNon2xx status error (§5.1.2 step 14a)")

	t.Run("HK-011 panic is void", func(t *testing.T) {
		srv := newTestServer(t, echoHandler(t))
		panicCalls := 0
		secondDecodeRan := false
		c := newTestClient(t, srv)
		c.OnPanic(func(context.Context, *Request, any) { panicCalls++ })
		t.Cleanup(hook9ReleaseIdleConns)

		var out map[string]any
		r := c.R()
		r.SetResult(&out)
		// Default reverse dispatch runs the request-level segment back to
		// front: the second registration (the panicking hook) runs first and
		// the first registration must still run afterwards.
		r.OnAfterDecode(func(context.Context, *Request, *Response, any, error) {
			secondDecodeRan = true
		})
		r.OnAfterDecode(func(context.Context, *Request, *Response, any, error) {
			panic("t06-decode-boom")
		})

		resp, err := r.Get("/")
		require.NoError(t, err, "an HK-011 panic MUST NOT affect the main flow")
		require.NotNil(t, resp)
		assert.True(t, secondDecodeRan, "remaining HK-011 hooks still run after a panic (§4.1.1 HK-011)")
		assert.Equal(t, 1, panicCalls, "HK-006 fired once for the recovered panic")
		require.NotNil(t, out, "the decode result is untouched")
		assert.Equal(t, "GET", out["method"])
	})
}

// TestPanicRecovery_BeforeRequest is T-12: HK-001 panicking with "boom" MUST
// be recovered — Do() returns an error containing "boom" (as
// *HookError{Panicked:true}), the process does not crash and HK-006 is
// called exactly once with the raw recovered value "boom" (hook spec §4.1.1,
// §4.3.3).
func TestPanicRecovery_BeforeRequest(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	panicCalls := 0
	var recoveredVal any
	errorCalls := 0
	c := newTestClient(t, srv)
	c.OnBeforeRequest(func(context.Context, *Request) error { panic("boom") })
	c.OnPanic(func(_ context.Context, _ *Request, recovered any) {
		panicCalls++
		recoveredVal = recovered
	})
	c.OnError(func(context.Context, *Request, *Response, error) { errorCalls++ })
	t.Cleanup(hook9ReleaseIdleConns)

	_, err := c.R().Get("/")
	require.Error(t, err, "the process MUST NOT crash; the panic surfaces as an error")
	assert.Contains(t, err.Error(), "boom")

	var hookErr *HookError
	require.True(t, errors.As(err, &hookErr))
	assert.True(t, hookErr.Panicked, "recovered panics are flagged Panicked:true")
	assert.Equal(t, "HK-001", hookErr.HookID)

	assert.Equal(t, 1, panicCalls, "HK-006 MUST be called exactly once")
	assert.Equal(t, "boom", recoveredVal, "HK-006 receives the raw recover() value unwrapped")
	assert.Equal(t, int32(0), hits.Load(), "the request was not sent")
	assert.Equal(t, 1, errorCalls, "the panic short-circuit fires HK-003 once (§4.3.3)")
}

// TestPanicRecovery_OnPanicItselfPanics_NoRecursion is T-13: an HK-006 hook
// that panics itself MUST be swallowed by the second-level guard — HK-006 is
// NOT triggered a second time and Do() still returns the original panic
// error (hook spec §4.1.1 HK-006 "防递归").
func TestPanicRecovery_OnPanicItselfPanics_NoRecursion(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	hk006Calls := 0
	var recoveredVal any
	c := newTestClient(t, srv)
	c.OnBeforeRequest(func(context.Context, *Request) error { panic("boom") })
	c.OnPanic(func(_ context.Context, _ *Request, recovered any) {
		hk006Calls++
		recoveredVal = recovered
		panic("hk006-secondary-boom")
	})
	t.Cleanup(hook9ReleaseIdleConns)

	_, err := c.R().Get("/")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "boom", "Do() still returns the original panic error")
	assert.NotContains(t, err.Error(), "hk006-secondary-boom", "the secondary panic is swallowed")

	var hookErr *HookError
	require.True(t, errors.As(err, &hookErr))
	assert.True(t, hookErr.Panicked)

	assert.Equal(t, 1, hk006Calls, "HK-006 MUST NOT be triggered recursively")
	assert.Equal(t, "boom", recoveredVal)
}

// TestZeroHookZeroAlloc is T-19 (engine-side R2/B6 signal): with zero hooks
// registered, every dispatch entry point MUST return after its length checks
// with exactly zero allocations — no defer, no closure, no iterator
// (hook spec §5.3.1 "零 Hook 快速路径", §5.5.3; 14-testing §5.1 B6
// "空切片 Hook 分派开销 MUST == 0 allocs"). The full-Do() delta against the
// stdlib baseline ("排除请求本身必要分配") is the benchmark pair
// BenchmarkNoHooks_Get / BenchmarkStdlibBaseline_Get (12-perf §4.1).
func TestZeroHookZeroAlloc(t *testing.T) {
	c := New()
	r := c.R()
	ctx := context.Background()
	httpReq := httptest.NewRequest(http.MethodGet, "http://resty.invalid/", nil)
	resp := newResponse(r, nil, nil, time.Time{}, nil)
	errSentinel := errors.New("t19-sentinel")
	var recoveredBoxed any = "t19"

	const runs = 100
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		_ = c.dispatchRequestHooks(ctx, r)
	}), "HK-001 empty-slice dispatch MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		_ = c.dispatchRawRequestHooks(ctx, r, httpReq)
	}), "HK-010 empty-slice dispatch MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		_ = c.dispatchResponseHooks(ctx, r, resp)
	}), "HK-002 empty-slice dispatch MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		c.dispatchAfterDecodeHooks(ctx, r, resp, nil, nil)
	}), "HK-011 empty-slice dispatch MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		c.notifyError(ctx, r, resp, errSentinel)
	}), "HK-003 empty-slice dispatch MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		c.notifyRetry(ctx, r, resp, nil, 1)
	}), "HK-005 empty-slice dispatch MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		c.notifyPanic(ctx, r, recoveredBoxed)
	}), "HK-006 empty-slice dispatch MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		_ = evaluateRetryConditions(ctx, r, resp, nil, nil)
	}), "HK-004 empty-slice evaluation MUST allocate 0")
}

// TestPerf_HookDispatchZeroAlloc is T-59: with Client-level AND Request-level
// hooks coexisting, the dispatch itself MUST still allocate zero — the engine
// walks the two read-only slices as segments and never merges or copies them
// per request (hook spec §5.5.2 "分段迭代", §4.4 "Request 级不复制").
func TestPerf_HookDispatchZeroAlloc(t *testing.T) {
	c := New()
	c.OnBeforeRequest(hook9NoopRequestHook).
		OnRequestBuilt(hook9NoopRawRequestHook).
		OnAfterResponse(hook9NoopResponseHook).
		OnAfterDecode(hook9NoopAfterDecodeHook).
		OnError(hook9NoopErrorHook).
		OnRetry(hook9NoopRetryHook).
		OnPanic(hook9NoopPanicHook).
		AddRetryCondition(hook9FalseCondition)

	r := c.R()
	r.OnBeforeRequest(hook9NoopRequestHook).
		OnRequestBuilt(hook9NoopRawRequestHook).
		OnAfterResponse(hook9NoopResponseHook).
		OnAfterDecode(hook9NoopAfterDecodeHook).
		OnError(hook9NoopErrorHook).
		OnRetry(hook9NoopRetryHook).
		AddRetryCondition(hook9FalseCondition)

	ctx := context.Background()
	httpReq := httptest.NewRequest(http.MethodGet, "http://resty.invalid/", nil)
	resp := newResponse(r, nil, nil, time.Time{}, nil)
	errSentinel := errors.New("t59-sentinel")
	var resultBoxed any = &struct{}{}
	var recoveredBoxed any = "t59"

	const runs = 100
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		_ = c.dispatchRequestHooks(ctx, r)
	}), "HK-001 segmented dispatch (client+request) MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		_ = c.dispatchRawRequestHooks(ctx, r, httpReq)
	}), "HK-010 segmented dispatch (client+request) MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		_ = c.dispatchResponseHooks(ctx, r, resp)
	}), "HK-002 segmented reverse dispatch (client+request) MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		c.dispatchAfterDecodeHooks(ctx, r, resp, resultBoxed, nil)
	}), "HK-011 segmented reverse dispatch (client+request) MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		c.notifyError(ctx, r, resp, errSentinel)
	}), "HK-003 segmented dispatch (client+request) MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		c.notifyRetry(ctx, r, resp, nil, 1)
	}), "HK-005 segmented dispatch (client+request) MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		c.notifyPanic(ctx, r, recoveredBoxed)
	}), "HK-006 dispatch (client-level only) MUST allocate 0")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		_ = evaluateRetryConditions(ctx, r, resp, nil, nil)
	}), "HK-004 segmented evaluation (client+request) MUST allocate 0")
}

// TestPerf_SegmentIterationOrder is T-60: under segmented iteration the
// *HookError.Index MUST equal the logical global index (clientLen +
// requestIdx), identical to merged-slice semantics — for forward (HK-001,
// HK-010) and reverse (HK-002) dispatch alike (hook spec §5.3.1, §4.3.4).
func TestPerf_SegmentIterationOrder(t *testing.T) {
	errBoom := errors.New("t60-boom")
	newSrv := func(t *testing.T, hits *atomic.Int32) *httptest.Server {
		return newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		})
	}

	t.Run("HK-001 request segment global index", func(t *testing.T) {
		var hits atomic.Int32
		srv := newSrv(t, &hits)
		c := newTestClient(t, srv)
		c.OnBeforeRequest(hook9NoopRequestHook).OnBeforeRequest(hook9NoopRequestHook)
		t.Cleanup(hook9ReleaseIdleConns)

		r := c.R()
		r.OnBeforeRequest(hook9NoopRequestHook)
		r.OnBeforeRequest(func(context.Context, *Request) error { return errBoom }) // requestIdx 1
		_, err := r.Get("/")
		require.Error(t, err)

		var hookErr *HookError
		require.True(t, errors.As(err, &hookErr))
		assert.Equal(t, "HK-001", hookErr.HookID)
		assert.Equal(t, 3, hookErr.Index, "clientLen(2) + requestIdx(1) == logical global index 3")
		assert.Equal(t, "request", hookErr.Level)
		assert.Equal(t, int32(0), hits.Load())
	})

	t.Run("HK-001 client segment global index", func(t *testing.T) {
		var hits atomic.Int32
		srv := newSrv(t, &hits)
		c := newTestClient(t, srv)
		c.OnBeforeRequest(hook9NoopRequestHook)
		c.OnBeforeRequest(func(context.Context, *Request) error { return errBoom }) // clientIdx 1
		t.Cleanup(hook9ReleaseIdleConns)

		_, err := c.R().Get("/")
		require.Error(t, err)

		var hookErr *HookError
		require.True(t, errors.As(err, &hookErr))
		assert.Equal(t, 1, hookErr.Index)
		assert.Equal(t, "client", hookErr.Level)
		assert.Equal(t, int32(0), hits.Load())
	})

	t.Run("HK-002 reverse dispatch keeps logical index", func(t *testing.T) {
		var hits atomic.Int32
		srv := newSrv(t, &hits)
		c := newTestClient(t, srv)
		c.OnAfterResponse(hook9NoopResponseHook).OnAfterResponse(hook9NoopResponseHook)
		t.Cleanup(hook9ReleaseIdleConns)

		r := c.R()
		r.OnAfterResponse(func(context.Context, *Request, *Response) error { return errBoom }) // requestIdx 0, runs second
		r.OnAfterResponse(hook9NoopResponseHook)                                               // requestIdx 1, runs first (reverse)
		_, err := r.Get("/")
		require.Error(t, err)

		var hookErr *HookError
		require.True(t, errors.As(err, &hookErr))
		assert.Equal(t, "HK-002", hookErr.HookID)
		assert.Equal(t, 2, hookErr.Index, "reverse walk order does not change the logical global index clientLen(2)+requestIdx(0)")
		assert.Equal(t, "request", hookErr.Level)
		assert.Equal(t, int32(1), hits.Load())
	})

	t.Run("HK-010 error short-circuits with global index", func(t *testing.T) {
		var hits atomic.Int32
		srv := newSrv(t, &hits)
		errorCalls := 0
		c := newTestClient(t, srv)
		c.OnRequestBuilt(hook9NoopRawRequestHook).OnRequestBuilt(hook9NoopRawRequestHook)
		c.OnError(func(context.Context, *Request, *Response, error) { errorCalls++ })
		t.Cleanup(hook9ReleaseIdleConns)

		r := c.R()
		r.OnRequestBuilt(hook9NoopRawRequestHook)
		r.OnRequestBuilt(func(context.Context, *http.Request) error { return errBoom }) // requestIdx 1
		_, err := r.Get("/")
		require.Error(t, err)

		var hookErr *HookError
		require.True(t, errors.As(err, &hookErr))
		assert.Equal(t, "HK-010", hookErr.HookID)
		assert.Equal(t, 3, hookErr.Index)
		assert.False(t, hookErr.Panicked)
		assert.Equal(t, int32(0), hits.Load(), "the wire-finalized request MUST NOT be sent (§4.3.3)")
		assert.Equal(t, 1, errorCalls, "the HK-010 short-circuit fires HK-003 once (§4.3.3)")
	})
}

// TestHookPanic_BeforeRequest_OnPanicFired_BodyClosed is T-61: HK-001[0]
// panicking with "boom" MUST trigger HK-006 exactly once with
// recovered=="boom", HK-001[1] MUST NOT run, the request MUST NOT be sent,
// Do() returns an error containing "boom" and the already-built request body
// is closed (hook spec §4.1.1, §4.3.3, §5.4.1/§5.4.3).
func TestHookPanic_BeforeRequest_OnPanicFired_BodyClosed(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	panicCalls := 0
	var recoveredVal any
	secondRan := false
	c := newTestClient(t, srv)
	c.OnPanic(func(_ context.Context, _ *Request, recovered any) {
		panicCalls++
		recoveredVal = recovered
	})
	c.OnBeforeRequest(func(context.Context, *Request) error { panic("boom") })
	c.OnBeforeRequest(func(context.Context, *Request) error {
		secondRan = true
		return nil
	})
	t.Cleanup(hook9ReleaseIdleConns)

	trc := &trackingReadCloser{Reader: strings.NewReader("t61-payload")}
	_, err := c.R().SetBodyStream(trc).Post("/")
	require.Error(t, err, "the process MUST NOT crash; the panic surfaces as an error")
	assert.Contains(t, err.Error(), "boom")

	var hookErr *HookError
	require.True(t, errors.As(err, &hookErr))
	assert.True(t, hookErr.Panicked)
	assert.Equal(t, "HK-001", hookErr.HookID)
	assert.Equal(t, 0, hookErr.Index)

	assert.Equal(t, 1, panicCalls, "HK-006 MUST fire exactly once")
	assert.Equal(t, "boom", recoveredVal)
	assert.False(t, secondRan, "HK-001[1] MUST NOT execute after the panic")
	assert.Equal(t, int32(0), hits.Load(), "the request MUST NOT be sent")
	assert.True(t, trc.closed.Load(), "the built httpReq.Body MUST be closed on the short-circuit (§5.4.3)")
	assert.Equal(t, int32(1), trc.closeCount.Load(), "closed exactly once by the engine")
}

// TestHookPanic_AfterResponse_SkipsRemaining_BodyDrained is T-62: a panicking
// HK-002 (executed first under the default reverse dispatch: the last
// registration) MUST skip the remaining HK-002 hooks, MUST trigger HK-006,
// MUST return *HookError{Panicked:true} — and the buffered body's connection
// MUST still be drained and closed, proven by the next request reusing the
// same keep-alive connection (hook spec §4.3.3, §5.4.2).
func TestHookPanic_AfterResponse_SkipsRemaining_BodyDrained(t *testing.T) {
	var remotes hook9RemoteLog
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		remotes.add(r.RemoteAddr)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})

	panicCalls := 0
	skippedRan := false
	c := newTestClient(t, srv)
	c.OnPanic(func(context.Context, *Request, any) { panicCalls++ })
	t.Cleanup(hook9ReleaseIdleConns)

	// Request 1: request-level HK-002 pair. Reverse dispatch runs the last
	// registration (the panicking hook, logical index 1) first; the first
	// registration (logical index 0) must then be skipped.
	r1 := c.R()
	r1.OnAfterResponse(func(context.Context, *Request, *Response) error {
		skippedRan = true
		return nil
	})
	r1.OnAfterResponse(func(context.Context, *Request, *Response) error {
		panic("t62-boom")
	})
	_, err := r1.Get("/")
	require.Error(t, err)

	var hookErr *HookError
	require.True(t, errors.As(err, &hookErr))
	assert.True(t, hookErr.Panicked, "the panic surfaces as *HookError{Panicked:true}")
	assert.Equal(t, "HK-002", hookErr.HookID)
	assert.Equal(t, 1, hookErr.Index)
	assert.False(t, skippedRan, "the remaining HK-002 hooks MUST be skipped after the panic")
	assert.Equal(t, 1, panicCalls, "HK-006 MUST fire")

	// Request 2 (clean): reusing the same connection proves the body was
	// drained and closed by the cleanup defer despite the panic (§5.4.2).
	resp2, err2 := c.R().Get("/")
	require.NoError(t, err2)
	require.NotNil(t, resp2)

	got := remotes.all()
	require.Len(t, got, 2)
	assert.Equal(t, got[0], got[1], "the keep-alive connection stayed reusable (body drained and closed)")
}

// TestHookError_ShortCircuit_ResourcesReleased is T-63: HK-001[1] returning
// an error MUST skip HK-001[2], MUST NOT send the request and MUST close the
// already-built httpReq.Body — no connection is ever opened, so nothing can
// leak (hook spec §4.3.3, §5.4.3).
func TestHookError_ShortCircuit_ResourcesReleased(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	errBoom := errors.New("t63-boom")
	thirdRan := false
	c := newTestClient(t, srv)
	c.OnBeforeRequest(hook9NoopRequestHook)
	c.OnBeforeRequest(func(context.Context, *Request) error { return errBoom })
	c.OnBeforeRequest(func(context.Context, *Request) error {
		thirdRan = true
		return nil
	})
	t.Cleanup(hook9ReleaseIdleConns)

	trc := &trackingReadCloser{Reader: strings.NewReader("t63-payload")}
	_, err := c.R().SetBodyStream(trc).Post("/")
	require.Error(t, err)

	var hookErr *HookError
	require.True(t, errors.As(err, &hookErr))
	assert.Equal(t, "HK-001", hookErr.HookID)
	assert.Equal(t, 1, hookErr.Index)
	assert.False(t, hookErr.Panicked)

	assert.False(t, thirdRan, "HK-001[2] MUST NOT execute after the short-circuit")
	assert.Equal(t, int32(0), hits.Load(), "the request MUST NOT be sent")
	assert.True(t, trc.closed.Load(), "the built httpReq.Body MUST be closed (§5.4.3)")
	assert.Equal(t, int32(1), trc.closeCount.Load())
}

// TestHookDeadlinePropagation_NoInfiniteBlock is T-64: an HK-001 hook
// blocking on <-ctx.Done() with a 50ms deadline MUST NOT block Do() forever —
// after the deadline the engine's per-hook ctx check returns
// context.DeadlineExceeded, the remaining hooks are skipped and nothing is
// sent (hook spec §5.1.1: "引擎 MUST 在每个 Hook 调用前检查 ctx.Err()").
func TestHookDeadlinePropagation_NoInfiniteBlock(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	secondRan := false
	c := newTestClient(t, srv)
	c.OnBeforeRequest(func(ctx context.Context, _ *Request) error {
		<-ctx.Done() // block until the deadline fires
		return nil
	})
	c.OnBeforeRequest(func(context.Context, *Request) error {
		secondRan = true
		return nil
	})
	t.Cleanup(hook9ReleaseIdleConns)

	// start is taken BEFORE the deadline context is created so the measured
	// window covers the full 50ms budget (the deadline clock starts inside
	// WithTimeout).
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := c.R().SetContext(ctx).Get("/")
	elapsed := time.Since(start)

	require.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded, "the raw ctx error is returned (§5.1.1)")
	assert.GreaterOrEqual(t, elapsed, 50*time.Millisecond, "the hook really blocked until the deadline")
	assert.Less(t, elapsed, 5*time.Second, "Do() MUST return promptly after the deadline (no infinite block)")
	assert.False(t, secondRan, "the engine checks ctx.Err() before every hook call")
	assert.Equal(t, int32(0), hits.Load(), "the request MUST NOT be sent")
}

// TestHookNilMutation_Defensive is T-65: an HK-001 hook clearing the body
// (req.SetBody(nil)) MUST NOT panic the engine; the request is built and sent
// safely and the wire ContentLength stays consistent with the actual body
// length (hook spec §4.3.2, §5.4.3 defensive handling).
func TestHookNilMutation_Defensive(t *testing.T) {
	t.Run("GET with SetBody(nil) in HK-001", func(t *testing.T) {
		var gotLength atomic.Int64
		var gotBodyLen atomic.Int64
		srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			gotLength.Store(r.ContentLength)
			gotBodyLen.Store(int64(len(body)))
			w.WriteHeader(http.StatusOK)
		})

		c := newTestClient(t, srv)
		c.OnBeforeRequest(func(_ context.Context, req *Request) error {
			req.SetBody(nil) // clear every body representation
			return nil
		})
		t.Cleanup(hook9ReleaseIdleConns)

		resp, err := c.R().Get("/")
		require.NoError(t, err, "the engine MUST NOT panic or fail on a nil body mutation")
		require.NotNil(t, resp)
		assert.Equal(t, int64(0), gotLength.Load(), "zero-length body → ContentLength 0")
		assert.Equal(t, int64(0), gotBodyLen.Load())
	})

	t.Run("POST body cleared in HK-001 stays consistent", func(t *testing.T) {
		type wireObservation struct {
			contentLength int64
			bodyLen       int64
		}
		var mu sync.Mutex
		var observed wireObservation
		srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			observed = wireObservation{contentLength: r.ContentLength, bodyLen: int64(len(body))}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		})

		c := newTestClient(t, srv)
		c.OnBeforeRequest(func(_ context.Context, req *Request) error {
			req.SetBody(nil)
			return nil
		})
		t.Cleanup(hook9ReleaseIdleConns)

		resp, err := c.R().SetBody("hello").Post("/")
		require.NoError(t, err, "no panic; the engine handles the cleared body safely")
		require.NotNil(t, resp)

		mu.Lock()
		defer mu.Unlock()
		require.GreaterOrEqual(t, observed.contentLength, int64(0))
		assert.Equal(t, observed.contentLength, observed.bodyLen,
			"ContentLength MUST match the actual body length on the wire")
	})
}

// TestHook_EngineSpawnsNoGoroutine_goleak is T-66: running Do() with
// synchronous hooks under goleak.VerifyNone MUST show no new goroutines —
// the engine dispatches hooks inline and never spawns goroutines for them
// (hook spec §5.2 synchronous execution model).
func TestHook_EngineSpawnsNoGoroutine_goleak(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close() // idempotent safety net for early assertion failures

	c := New().SetBaseURL(srv.URL)
	c.OnBeforeRequest(hook9NoopRequestHook).
		OnRequestBuilt(hook9NoopRawRequestHook).
		OnAfterResponse(hook9NoopResponseHook).
		OnError(hook9NoopErrorHook).
		OnRetry(hook9NoopRetryHook).
		OnPanic(hook9NoopPanicHook)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, int32(1), hits.Load())

	// Full teardown BEFORE the leak verification: client-side idle
	// connections first, then the server (Close blocks until outstanding
	// work completes), so no transport goroutine outlives the check.
	hook9ReleaseIdleConns()
	srv.Close()

	goleak.VerifyNone(t)
}

// TestResponseBody_DoubleClose_Safe is T-67: an HK-002 hook actively closing
// resp.RawResponse().Body followed by the engine cleanup frame's second
// Close() MUST be idempotent and panic-free, the connection state MUST stay
// consistent and the double release MUST NOT kill a new connection — proven
// by the follow-up request reusing the same keep-alive connection
// (hook spec §5.4.1, §5.4.2).
func TestResponseBody_DoubleClose_Safe(t *testing.T) {
	var remotes hook9RemoteLog
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		remotes.add(r.RemoteAddr)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})

	c := newTestClient(t, srv)
	t.Cleanup(hook9ReleaseIdleConns)

	r1 := c.R()
	r1.OnAfterResponse(func(_ context.Context, _ *Request, resp *Response) error {
		// First Close() from inside the hook; the engine's cleanup defer
		// performs the second one when the attempt frame returns.
		_ = resp.RawResponse().Body.Close()
		return nil
	})
	resp1, err1 := r1.Get("/")
	require.NoError(t, err1, "the double close is idempotent and panic-free")
	require.NotNil(t, resp1)
	assert.Equal(t, http.StatusOK, resp1.StatusCode())

	resp2, err2 := c.R().Get("/")
	require.NoError(t, err2)
	require.NotNil(t, resp2)

	got := remotes.all()
	require.Len(t, got, 2)
	assert.Equal(t, got[0], got[1],
		"the connection state stayed consistent: the second request reused the healthy keep-alive connection")
}

// TestPipelineShortCircuit_RequestBuilt_ClientSegment is the M2-G gate
// addition for hook_engine.go dispatchRawRequestHooks segment 1 (hook spec
// §5.1.2 step 9, §4.3.3): a CLIENT-level HK-010 hook returning an error MUST
// short-circuit the chain exactly like its request-level counterpart (T-60)
// — the remaining client hooks and the whole request segment are skipped,
// the wire-finalized request is NOT sent, the error is wrapped as
// *HookError{HookID:"HK-010", Level:"client"}, HK-003 fires exactly once
// with a nil resp, and the engine's post-build short-circuit duty closes the
// already-built httpReq.Body (§5.4.3, 12-perf §3.1 exit-path table).
func TestPipelineShortCircuit_RequestBuilt_ClientSegment(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	errBoom := errors.New("hk010-client-boom")
	var hr hookRecorder
	thirdRan := false
	requestRan := false
	errorCalls := 0
	var onErrorResp *Response
	c := newTestClient(t, srv)
	c.OnRequestBuilt(func(context.Context, *http.Request) error {
		hr.record(HookIDOnRequestBuilt, "client", 0)
		return nil
	})
	c.OnRequestBuilt(func(context.Context, *http.Request) error {
		hr.record(HookIDOnRequestBuilt, "client", 1)
		return errBoom
	})
	c.OnRequestBuilt(func(context.Context, *http.Request) error {
		thirdRan = true
		hr.record(HookIDOnRequestBuilt, "client", 2)
		return nil
	})
	c.OnAfterResponse(func(context.Context, *Request, *Response) error {
		hr.record(HookIDOnAfterResponse, "client", 0)
		return nil
	})
	c.OnError(func(_ context.Context, _ *Request, resp *Response, _ error) {
		errorCalls++
		onErrorResp = resp
		hr.record(HookIDOnError, "client", 0)
	})
	t.Cleanup(hook9ReleaseIdleConns)

	// Streaming body: httpReq.Body IS the tracked closer, so the engine's
	// post-build short-circuit close duty (§5.4.3) is observable end to end.
	trc := &trackingReadCloser{Reader: strings.NewReader("hk010-client-payload")}
	r := c.R()
	r.OnRequestBuilt(func(context.Context, *http.Request) error {
		requestRan = true
		hr.record(HookIDOnRequestBuilt, "request", 0)
		return nil
	})
	_, err := r.SetBodyStream(trc).Post("/")
	require.Error(t, err)

	var hookErr *HookError
	require.True(t, errors.As(err, &hookErr), "the short-circuit error MUST be a *HookError")
	assert.Equal(t, "HK-010", hookErr.HookID)
	assert.Equal(t, "OnRequestBuilt", hookErr.HookName, "§7.3: HookName is the human-readable name")
	assert.Equal(t, 1, hookErr.Index, "client-segment index (no clientLen offset)")
	assert.Equal(t, "client", hookErr.Level)
	assert.False(t, hookErr.Panicked)
	assert.ErrorIs(t, err, errBoom, "Unwrap keeps the original error reachable (T-33)")

	assert.False(t, thirdRan, "HK-010 client[2] MUST NOT execute after the short-circuit")
	assert.False(t, requestRan, "the request segment MUST NOT execute after a client-segment error")
	assert.Equal(t, int32(0), hits.Load(), "the wire-finalized request MUST NOT be sent (§4.3.3)")
	assert.Equal(t, 1, errorCalls, "HK-003 fires exactly once")
	assert.Nil(t, onErrorResp, "§4.3.2 nil-arg matrix: no HTTP response was received → HK-003 resp is nil")
	assert.True(t, trc.closed.Load(), "the built httpReq.Body MUST be closed on the HK-010 short-circuit (§5.4.3)")
	assert.Equal(t, int32(1), trc.closeCount.Load(), "closed exactly once by the engine")
	assert.Equal(t, []string{
		"HK-010/client/0",
		"HK-010/client/1",
		"HK-003/client/0",
	}, hr.order(), "HK-002 never fires; HK-003 fires once on the final failure exit")
}

// TestPipelineShortCircuit_AfterResponse_ForwardOrder is the M2-G gate
// addition for hook_engine.go dispatchResponseHooks under
// SetReverseResponseHooks(false) (hook spec §6.4.2a escape switch, §4.3.3):
// the forward order Client→Request MUST preserve the pipeline short-circuit
// semantics — a client-segment error skips the whole request segment, a
// request-segment error propagates with the logical global Index (clientLen
// + requestIdx, T-60), and HK-003 always observes the non-nil resp (T-05).
func TestPipelineShortCircuit_AfterResponse_ForwardOrder(t *testing.T) {
	newSrv := func(t *testing.T, hits *atomic.Int32) *httptest.Server {
		return newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		})
	}

	t.Run("client segment error skips the request segment", func(t *testing.T) {
		var hits atomic.Int32
		srv := newSrv(t, &hits)
		errBoom := errors.New("hk002-forward-client-boom")
		var hr hookRecorder
		errorCalls := 0
		var onErrorResp *Response
		c := newTestClient(t, srv)
		c.SetReverseResponseHooks(false)
		c.OnAfterResponse(func(context.Context, *Request, *Response) error {
			hr.record(HookIDOnAfterResponse, "client", 0)
			return nil
		})
		c.OnAfterResponse(func(context.Context, *Request, *Response) error {
			hr.record(HookIDOnAfterResponse, "client", 1)
			return errBoom
		})
		c.OnAfterResponse(func(context.Context, *Request, *Response) error {
			hr.record(HookIDOnAfterResponse, "client", 2)
			return nil
		})
		c.OnError(func(_ context.Context, _ *Request, resp *Response, _ error) {
			errorCalls++
			onErrorResp = resp
			hr.record(HookIDOnError, "client", 0)
		})
		t.Cleanup(hook9ReleaseIdleConns)

		r := c.R()
		r.OnAfterResponse(func(context.Context, *Request, *Response) error {
			hr.record(HookIDOnAfterResponse, "request", 0)
			return nil
		})
		r.OnAfterResponse(func(context.Context, *Request, *Response) error {
			hr.record(HookIDOnAfterResponse, "request", 1)
			return nil
		})
		_, err := r.Get("/")
		require.Error(t, err)

		var hookErr *HookError
		require.True(t, errors.As(err, &hookErr))
		assert.Equal(t, "HK-002", hookErr.HookID)
		assert.Equal(t, "OnAfterResponse", hookErr.HookName, "§7.3: HookName is the human-readable name")
		assert.Equal(t, 1, hookErr.Index)
		assert.Equal(t, "client", hookErr.Level)
		assert.False(t, hookErr.Panicked)
		assert.ErrorIs(t, err, errBoom)

		assert.Equal(t, int32(1), hits.Load(), "the request itself was sent and answered")
		assert.Equal(t, []string{
			"HK-002/client/0",
			"HK-002/client/1",
			"HK-003/client/0",
		}, hr.order(), "forward mode: client[2] and the whole request segment are skipped (§6.4.2a, §4.3.3)")
		assert.Equal(t, 1, errorCalls, "HK-003 fires exactly once")
		assert.NotNil(t, onErrorResp, "T-05: HK-002 short-circuit passes the actual resp to HK-003")
	})

	t.Run("request segment error propagates with the global index", func(t *testing.T) {
		var hits atomic.Int32
		srv := newSrv(t, &hits)
		errBoom := errors.New("hk002-forward-request-boom")
		var hr hookRecorder
		errorCalls := 0
		var onErrorResp *Response
		c := newTestClient(t, srv)
		c.SetReverseResponseHooks(false)
		c.OnAfterResponse(func(context.Context, *Request, *Response) error {
			hr.record(HookIDOnAfterResponse, "client", 0)
			return nil
		})
		c.OnAfterResponse(func(context.Context, *Request, *Response) error {
			hr.record(HookIDOnAfterResponse, "client", 1)
			return nil
		})
		c.OnError(func(_ context.Context, _ *Request, resp *Response, _ error) {
			errorCalls++
			onErrorResp = resp
			hr.record(HookIDOnError, "client", 0)
		})
		t.Cleanup(hook9ReleaseIdleConns)

		r := c.R()
		r.OnAfterResponse(func(context.Context, *Request, *Response) error {
			hr.record(HookIDOnAfterResponse, "request", 0)
			return errBoom // logical global index = clientLen(2) + 0
		})
		r.OnAfterResponse(func(context.Context, *Request, *Response) error {
			hr.record(HookIDOnAfterResponse, "request", 1)
			return nil
		})
		_, err := r.Get("/")
		require.Error(t, err)

		var hookErr *HookError
		require.True(t, errors.As(err, &hookErr))
		assert.Equal(t, "HK-002", hookErr.HookID)
		assert.Equal(t, 2, hookErr.Index, "clientLen(2) + requestIdx(0) == logical global index 2 (T-60)")
		assert.Equal(t, "request", hookErr.Level)
		assert.False(t, hookErr.Panicked)
		assert.ErrorIs(t, err, errBoom)

		assert.Equal(t, int32(1), hits.Load())
		assert.Equal(t, []string{
			"HK-002/client/0",
			"HK-002/client/1",
			"HK-002/request/0",
			"HK-003/client/0",
		}, hr.order(), "forward mode: both client hooks run, request[1] is skipped after the error")
		assert.Equal(t, 1, errorCalls, "HK-003 fires exactly once")
		assert.NotNil(t, onErrorResp, "T-05: HK-003 observes the non-nil resp")
	})
}

// TestHookNameForID is the M2-G gate addition for the hookNameForID cold-path
// lookup (11-api §7.3: HookError.HookName carries the human-readable name,
// e.g. "OnBeforeRequest"): every pipeline hook point maps to its registered
// name — including OnAfterDecode, which no *HookError ever carries because
// HK-011 is void — and an unknown ID falls back to the ID itself so HookName
// is never empty (hook_engine.go hookNameForID GoDoc).
func TestHookNameForID(t *testing.T) {
	tests := []struct {
		hookID string
		want   string
	}{
		{HookIDOnBeforeRequest, "OnBeforeRequest"},
		{HookIDOnAfterResponse, "OnAfterResponse"},
		{HookIDOnRequestBuilt, "OnRequestBuilt"},
		{HookIDOnAfterDecode, "OnAfterDecode"},
		// M3-G coverage addition: the M3-05 event-hook IDs (hook_engine.go
		// hookNameForID OnError/OnRetry/OnPanic cases, 13-obs §2.3 hook_name).
		{HookIDOnError, "OnError"},
		{HookIDOnRetry, "OnRetry"},
		{HookIDOnPanic, "OnPanic"},
		{"HK-999", "HK-999"}, // unknown ID → the ID itself (never empty)
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, hookNameForID(tt.hookID), "hookNameForID(%q)", tt.hookID)
	}
}

// ---------------------------------------------------------------------------
// M3-G coverage wave (cov* prefix; shared covLogSink lives in
// coverage_gap_test.go): the M3-05 observation helpers (hookTimerStart timed
// arm, observeHookDispatch slow-hook warning + timed V(2) trace), the
// logHookPanic sink arm, the safeCallRawRequestHook recover arm and the
// per-segment ctx.Err() guards of the three pipeline dispatchers.
// ---------------------------------------------------------------------------

// TestCovHookObservation_SlowHook covers hook_engine.go hookTimerStart
// (positive-threshold arm) and observeHookDispatch (timed slow-hook warning +
// timed V(2) "hook dispatched" trace): with SetSlowHookThreshold(1ns) a
// sleeping HK-001 hook MUST produce the V(1) "slow hook detected" line — a
// notable-degradation event, NOT an Error (hook spec §5.2.1/§8.1.2, 13-obs
// §2.2) — and every timed dispatch MUST carry duration_us at V(2) (13-obs
// §2.2 V(2) row; §2.3 field whitelist).
func TestCovHookObservation_SlowHook(t *testing.T) {
	sink := &covLogSink{enabledFn: func(level int) bool { return level <= 2 }}
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	c.SetLogger(logr.New(sink))
	c.SetSlowHookThreshold(time.Nanosecond)
	c.OnBeforeRequest(func(context.Context, *Request) error {
		time.Sleep(2 * time.Millisecond) // comfortably over the 1ns threshold
		return nil
	})
	t.Cleanup(releaseDefaultIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	var sawSlow, sawTimedDispatch bool
	for _, e := range sink.infoEntries() {
		switch e.msg {
		case "slow hook detected":
			sawSlow = true
			assert.Equal(t, 1, e.level, "the slow-hook warning is a V(1) event (13-obs §2.2)")
			if v, ok := e.kvValue("hook_id"); ok {
				assert.Equal(t, HookIDOnBeforeRequest, v)
			}
			if v, ok := e.kvValue("hook_name"); ok {
				assert.Equal(t, "OnBeforeRequest", v)
			}
			if v, ok := e.kvValue("level"); ok {
				assert.Equal(t, "client", v)
			}
			assert.True(t, e.hasKVKey("index"), "index is part of the §2.3 whitelist")
			assert.True(t, e.hasKVKey("duration_ms"), "the warning MUST carry duration_ms")
		case "hook dispatched":
			if e.hasKVKey("duration_us") {
				sawTimedDispatch = true
				assert.Equal(t, 2, e.level, "the dispatch trace is a V(2) event (13-obs §2.2)")
			}
		}
	}
	assert.True(t, sawSlow,
		"SetSlowHookThreshold(1ns) + a 2ms hook MUST trip the slow-hook warning (hook spec §5.2.1)")
	assert.True(t, sawTimedDispatch,
		"with timing active the V(2) trace MUST carry duration_us (13-obs §2.2)")
	assert.Equal(t, 0, sink.errorCount(),
		"a slow hook is a V(1) degradation event, NOT an Error (hook spec §8.1.2)")
}

// TestCovHookPanic_RequestBuilt covers hook_engine.go safeCallRawRequestHook
// (recover arm) and logHookPanic (attached-sink arm): a panicking HK-010 hook
// MUST surface as *HookError{Panicked:true} with the HK-010 coordinates,
// fire HK-006 exactly once with the raw value and emit the logr.Error line
// (hook spec §5.1.2 PANIC PATH, §4.1.1 HK-010; 13-obs §2.2 "Hook panic").
func TestCovHookPanic_RequestBuilt(t *testing.T) {
	sink := &covLogSink{}
	var panicCalls atomic.Int32
	var panicValue atomic.Value
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	c.SetLogger(logr.New(sink))
	c.OnPanic(func(_ context.Context, _ *Request, recovered any) {
		panicCalls.Add(1)
		panicValue.Store(recovered)
	})
	c.OnRequestBuilt(func(context.Context, *http.Request) error {
		panic("cov-request-built-boom")
	})
	t.Cleanup(releaseDefaultIdleConns)

	_, err := c.R().Get("/")
	require.Error(t, err, "a panicking HK-010 hook MUST abort the attempt")

	var he *HookError
	require.ErrorAs(t, err, &he, "the panic MUST convert to *HookError (hook spec B.8)")
	assert.True(t, he.Panicked)
	assert.Equal(t, HookIDOnRequestBuilt, he.HookID)
	assert.Equal(t, "OnRequestBuilt", he.HookName,
		"HookName carries the human-readable name (11-api §7.3)")
	assert.Equal(t, "client", he.Level)
	assert.Equal(t, 0, he.Index)
	require.Error(t, he.Err)
	assert.Contains(t, he.Err.Error(), "cov-request-built-boom")

	assert.Equal(t, int32(1), panicCalls.Load(), "HK-006 MUST fire exactly once (T-12)")
	assert.Equal(t, "cov-request-built-boom", panicValue.Load(),
		"HK-006 receives the RAW recover() value, never wrapped (T-12)")
	assert.GreaterOrEqual(t, sink.errorCount(), 1,
		"logHookPanic MUST log at Error when a sink is attached (13-obs §2.2)")
}

// TestCovDispatch_ContextCancellation covers the per-segment ctx.Err() guard
// arms of the three pipeline dispatchers (hook_engine.go
// dispatchRequestHooks/dispatchRawRequestHooks/dispatchResponseHooks): once
// the context is canceled the remaining hooks of EVERY segment are skipped
// and the raw context error is returned (hook spec §5.1.1, T-20/T-64
// cancellation contract). Direct dispatcher calls keep the cancellation
// point deterministic: either the ctx is canceled up front (segment 1 guard)
// or a running hook cancels it (segment 2 guard).
func TestCovDispatch_ContextCancellation(t *testing.T) {
	httpReq := httptest.NewRequest(http.MethodGet, "http://resty.invalid/", nil)

	t.Run("HK-001 request segment guard", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := New()
		var clientRan, requestRan bool
		c.OnBeforeRequest(func(context.Context, *Request) error {
			clientRan = true
			cancel() // the client hook cancels mid-chain
			return nil
		})
		r := c.R()
		r.OnBeforeRequest(func(context.Context, *Request) error { requestRan = true; return nil })

		err := c.dispatchRequestHooks(ctx, r)
		assert.ErrorIs(t, err, context.Canceled, "the raw ctx error is returned (T-20)")
		assert.True(t, clientRan, "the client segment ran before the cancellation")
		assert.False(t, requestRan, "the request segment MUST be skipped after cancellation")
	})

	t.Run("HK-010 client segment guard", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // canceled up front
		defer cancel()
		c := New()
		var clientRan bool
		c.OnRequestBuilt(func(context.Context, *http.Request) error { clientRan = true; return nil })
		r := c.R()

		err := c.dispatchRawRequestHooks(ctx, r, httpReq)
		assert.ErrorIs(t, err, context.Canceled)
		assert.False(t, clientRan, "a pre-canceled ctx MUST skip even the first segment")
	})

	t.Run("HK-010 request segment guard", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := New()
		var clientRan, requestRan bool
		c.OnRequestBuilt(func(context.Context, *http.Request) error {
			clientRan = true
			cancel()
			return nil
		})
		r := c.R()
		r.OnRequestBuilt(func(context.Context, *http.Request) error { requestRan = true; return nil })

		err := c.dispatchRawRequestHooks(ctx, r, httpReq)
		assert.ErrorIs(t, err, context.Canceled)
		assert.True(t, clientRan)
		assert.False(t, requestRan, "the request segment MUST be skipped after cancellation")
	})

	t.Run("HK-002 reverse request segment guard", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // canceled up front
		defer cancel()
		c := New() // reverseResponseHooks defaults to true
		var requestRan bool
		r := c.R()
		r.OnAfterResponse(func(context.Context, *Request, *Response) error { requestRan = true; return nil })
		resp := newResponse(r, nil, nil, time.Time{}, nil)

		err := c.dispatchResponseHooks(ctx, r, resp)
		assert.ErrorIs(t, err, context.Canceled)
		assert.False(t, requestRan,
			"reverse order walks the request segment first — a pre-canceled ctx skips it")
	})

	t.Run("HK-002 reverse client segment guard", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := New() // reverse: request segment exits first, then client segment
		var requestRan, clientRan bool
		r := c.R()
		r.OnAfterResponse(func(context.Context, *Request, *Response) error {
			requestRan = true
			cancel()
			return nil
		})
		c.OnAfterResponse(func(context.Context, *Request, *Response) error { clientRan = true; return nil })
		resp := newResponse(r, nil, nil, time.Time{}, nil)

		err := c.dispatchResponseHooks(ctx, r, resp)
		assert.ErrorIs(t, err, context.Canceled)
		assert.True(t, requestRan)
		assert.False(t, clientRan, "the client segment MUST be skipped after cancellation")
	})

	t.Run("HK-002 forward client segment guard", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // canceled up front
		defer cancel()
		c := New()
		c.SetReverseResponseHooks(false) // escape hatch: forward Client→Request
		var clientRan bool
		c.OnAfterResponse(func(context.Context, *Request, *Response) error { clientRan = true; return nil })
		r := c.R()
		resp := newResponse(r, nil, nil, time.Time{}, nil)

		err := c.dispatchResponseHooks(ctx, r, resp)
		assert.ErrorIs(t, err, context.Canceled)
		assert.False(t, clientRan, "forward mode: a pre-canceled ctx skips the client segment")
	})

	t.Run("HK-002 forward request segment guard", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := New()
		c.SetReverseResponseHooks(false)
		var clientRan, requestRan bool
		c.OnAfterResponse(func(context.Context, *Request, *Response) error {
			clientRan = true
			cancel()
			return nil
		})
		r := c.R()
		r.OnAfterResponse(func(context.Context, *Request, *Response) error { requestRan = true; return nil })
		resp := newResponse(r, nil, nil, time.Time{}, nil)

		err := c.dispatchResponseHooks(ctx, r, resp)
		assert.ErrorIs(t, err, context.Canceled)
		assert.True(t, clientRan)
		assert.False(t, requestRan, "the request segment MUST be skipped after cancellation")
	})
}
