package resty

// Retry loop contract tests (M2-12).
//
// Assertion SSOT: hook spec §9.1 contract table (T-22/T-35), §9.1.2
// category 2 (T-68~T-73), §5.4.4 (retry resource safety) and §5.1.2
// (execution timing); docs/design/14-testing-strategy.md §3.2.7
// (T-158/T-159 — timeout_test.go explicitly deferred both to this file);
// docs/design/15-integration-ecosystem.md §2.3 (Retry-After precedence)
// and §2.4 (retry-loop timing invariants).
//
// Dedup note (task card): T-07~T-11 (HK-004 OR semantics, early-exit,
// RetryCount cap, HK-005 attempt semantics, HK-001 per-attempt) are already
// covered by hook_test.go (M2-09) and MUST NOT be re-implemented here.
// T-14 (HK-004 panic treated as false, no-retry shape) also lives there;
// T-71 below covers the distinct no-main-flow-impact contract (the OR
// continues past the panicked predicate and the original error survives).
//
// Attempt base note: the hook spec T-22 row still says "0,1,2"; appendix F
// Q2 (CLOSED) rules attempt to be 1-based, so the per-round sequence
// asserted here is [1,2,3] (aligned with 14-testing T-162 and the M2-12
// task-card ruling).
//
// Timing discipline (task card / 14-testing TP4): sequencing-only tests use
// FixedBackoff(time.Millisecond); duration assertions use tolerance bands
// that separate the capped from the uncapped behavior instead of exact
// sleep equality.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// retry12ReleaseIdleConns sweeps the GLOBAL http.DefaultTransport idle pool
// (stdlib/fallback transports) so the package-wide goleak guard (leak_test.go)
// stays green. P2-11 note: a default New() client dispatches through its OWN
// private transport clone — that pool is released via newTestClient's
// t.Cleanup(c.Close) or an explicit Close in the test body. Own-prefix
// wave-local helper of the M2-12 test files (task card G-04).
func retry12ReleaseIdleConns() {
	http.DefaultTransport.(*http.Transport).CloseIdleConnections()
}

// retry12Fault500 programs one faultServer call as a plain 500 response
// (14-testing §4.2 fault injection).
func retry12Fault500(w http.ResponseWriter, _ *http.Request) bool {
	w.WriteHeader(http.StatusInternalServerError)
	return true
}

// retry12RetryOn5xx is an HK-004 predicate asking for a retry when the
// attempt produced a 5xx response.
func retry12RetryOn5xx(_ context.Context, _ *Request, resp *Response, _ error) bool {
	return resp != nil && resp.StatusCode() >= 500
}

// retry12Attempts returns how many requests a faultServer has served so far
// (its per-call counter under its own mutex).
func retry12Attempts(t *testing.T, srv *faultServer) int {
	t.Helper()
	srv.mu.Lock()
	defer srv.mu.Unlock()
	return srv.callIdx
}

// errRetry12Transport is the synthetic network failure used by the offline
// boundary tests (T-71/T-72): the engine MUST preserve it through the
// errors.Is chain (11-api §7.4 rule 1).
var errRetry12Transport = errors.New("retry12: synthetic transport failure")

// retry12ProbeURL points at the RFC 2606 reserved .invalid TLD; no dial ever
// happens because these tests replace the transport (same offline pattern as
// context_test.go).
const retry12ProbeURL = "http://retry12.invalid/probe"

// retry12SyntheticRT returns a RoundTripper that fails with
// errRetry12Transport for the first failFirst calls (failFirst < 0: every
// call) and answers a synthetic 200 OK afterwards, plus the call counter.
func retry12SyntheticRT(failFirst int) (roundTripperFunc, *atomic.Int32) {
	var calls atomic.Int32
	rt := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		n := int(calls.Add(1))
		if failFirst < 0 || n <= failFirst {
			return nil, errRetry12Transport
		}
		return &http.Response{
			StatusCode:    http.StatusOK,
			Status:        "200 OK",
			Header:        make(http.Header),
			Body:          http.NoBody,
			ContentLength: 0,
			Request:       req,
		}, nil
	})
	return rt, &calls
}

// retry12BodyTracker wraps a response body, counting the bytes the engine
// reads through it and the Close calls. Close is delegated to the underlying
// body so the connection semantics stay intact (hook spec §5.4.5 option (a):
// ownership transferred to the engine).
type retry12BodyTracker struct {
	io.ReadCloser
	reads  atomic.Int64
	closes atomic.Int32
}

// Read counts the bytes pulled through the wrapper.
func (b *retry12BodyTracker) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.reads.Add(int64(n))
	return n, err
}

// Close counts the call and delegates to the wrapped body.
func (b *retry12BodyTracker) Close() error {
	b.closes.Add(1)
	return b.ReadCloser.Close()
}

// retry12BodyRecorder is an HK-007 transport wrapper recording every
// response body it sees (in RoundTrip order) as a retry12BodyTracker.
type retry12BodyRecorder struct {
	mu     sync.Mutex
	bodies []*retry12BodyTracker
}

// wrapper builds the TransportWrapper installing the trackers.
func (rec *retry12BodyRecorder) wrapper() TransportWrapper {
	return func(rt http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			resp, err := rt.RoundTrip(req)
			if resp != nil && resp.Body != nil {
				tr := &retry12BodyTracker{ReadCloser: resp.Body}
				resp.Body = tr
				rec.mu.Lock()
				rec.bodies = append(rec.bodies, tr)
				rec.mu.Unlock()
			}
			return resp, err
		})
	}
}

// snapshot returns a copy of the trackers recorded so far.
func (rec *retry12BodyRecorder) snapshot() []*retry12BodyTracker {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return append([]*retry12BodyTracker(nil), rec.bodies...)
}

// retry12LogSink is a recording logr.LogSink for the logr.Error assertions
// (hook spec §5.4.4 body-invariant violation). Client.logger is assigned
// directly: this M2-era helper predates SetLogger (landed in M3-04; same
// pattern as the other M2 test waves, e.g. m210LogSink).
type retry12LogSink struct {
	mu      sync.Mutex
	errs    []string
	errVals []error
}

// Init implements logr.LogSink.
func (s *retry12LogSink) Init(logr.RuntimeInfo) {}

// Enabled implements logr.LogSink; every level is enabled.
func (s *retry12LogSink) Enabled(int) bool { return true }

// Info implements logr.LogSink (not recorded).
func (s *retry12LogSink) Info(int, string, ...any) {}

// Error implements logr.LogSink and records the message and the error value
// of the call (P2-8: logr's Error contract carries a non-nil error, so the
// recorded errVals are assertable).
func (s *retry12LogSink) Error(err error, msg string, _ ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errs = append(s.errs, msg)
	s.errVals = append(s.errVals, err)
}

// firstErrorValue returns the error value of the first recorded Error call
// (nil-safe: nil when no Error call happened).
func (s *retry12LogSink) firstErrorValue() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.errVals) == 0 {
		return nil
	}
	return s.errVals[0]
}

// WithValues implements logr.LogSink.
func (s *retry12LogSink) WithValues(...any) logr.LogSink { return s }

// WithName implements logr.LogSink.
func (s *retry12LogSink) WithName(string) logr.LogSink { return s }

// countErrors returns how many Error calls were logged.
func (s *retry12LogSink) countErrors() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.errs)
}

// retry12MeasureRetryWait runs a two-attempt retry exchange (first response:
// 503 with an optional Retry-After header; second: 200) and returns the
// server-side measured gap between the first response being written and the
// second attempt arriving — the engine's actual backoff wait plus negligible
// loopback overhead (15-eco §2.3).
func retry12MeasureRetryWait(t *testing.T, retryAfter string, backoff time.Duration, retryTimeout time.Duration) time.Duration {
	t.Helper()
	var mu sync.Mutex
	var first, second time.Time
	hits := 0
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		hits++
		n := hits
		mu.Unlock()
		if n == 1 {
			if retryAfter != "" {
				w.Header().Set("Retry-After", retryAfter)
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			mu.Lock()
			first = time.Now()
			mu.Unlock()
			return
		}
		mu.Lock()
		second = time.Now()
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})

	c := newTestClient(t, srv)
	c.SetBackoffFunc(FixedBackoff(backoff)).
		SetRetryCount(1).
		AddRetryCondition(retry12RetryOn5xx)
	if retryTimeout > 0 {
		c.SetRetryTimeout(retryTimeout)
	}
	t.Cleanup(retry12ReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	mu.Lock()
	defer mu.Unlock()
	require.False(t, first.IsZero(), "the first attempt must have been served")
	require.False(t, second.IsZero(), "the retry must have been served")
	return second.Sub(first)
}

// TestAttemptInContext_UpdatesPerRound is T-22: across 3 attempts the ctx
// handed to HK-001 MUST carry the per-round attempt value. Per the M2-12
// task-card ruling (hook spec appendix F Q2 CLOSED: attempt is 1-based,
// aligned with 14-testing T-162) the sequence is [1,2,3]; the hook spec
// T-22 row's "0,1,2" is stale wording. The logical request ID is shared by
// all rounds (11-api §8.2).
func TestAttemptInContext_UpdatesPerRound(t *testing.T) {
	srv := newFaultServer(t, retry12Fault500, retry12Fault500)

	// The hook slices below are appended from hook bodies only: the engine
	// dispatches the hooks of one request serially on the caller's goroutine
	// (hook spec §5.1.1) and Do() joining that goroutine establishes the
	// happens-before for the assertions (same rationale as hook_test.go).
	var attempts []int
	var requestIDs []string
	c := newTestClient(t, srv.Server)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(2).
		AddRetryCondition(retry12RetryOn5xx).
		OnBeforeRequest(func(ctx context.Context, _ *Request) error {
			attempts = append(attempts, AttemptFromContext(ctx))
			requestIDs = append(requestIDs, RequestIDFromContext(ctx))
			return nil
		})
	t.Cleanup(retry12ReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, 3, retry12Attempts(t, srv), "500,500,200 → three attempts")

	assert.Equal(t, []int{1, 2, 3}, attempts,
		"the ctx attempt value MUST progress 1,2,3 across the rounds (1-based, appendix F Q2)")
	require.Len(t, requestIDs, 3)
	assert.NotEmpty(t, requestIDs[0], "HK-001 is a getter consumer, so the D-21 gate is open")
	assert.Equal(t, requestIDs[0], requestIDs[1])
	assert.Equal(t, requestIDs[1], requestIDs[2],
		"the logical request ID is shared by all retry rounds (11-api §8.2)")
}

// TestCtxCancelledDuringBackoff_NoOnRetry is T-35: cancelling the ctx while
// the engine is inside the backoff wait MUST skip HK-005 entirely and route
// straight to HK-003 with context.Canceled (hook spec §4.1.1 HK-005 "退避期间
// ctx 取消 MUST NOT 调用"; 15-eco §2.4 invariant 4; 11-api §5 RetryHook).
func TestCtxCancelledDuringBackoff_NoOnRetry(t *testing.T) {
	var hits atomic.Int32
	var once sync.Once
	firstServed := make(chan struct{})
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		once.Do(func() { close(firstServed) })
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("fault"))
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var onRetryCalls, onErrorCalls atomic.Int32
	var onErrorErr error
	c := newTestClient(t, srv)
	// A 400ms backoff: long enough for the delayed cancellation below to
	// land reliably inside the wait window (§5.1.2 step 13c) instead of
	// before it, short enough to keep the test fast. A missing ctx.Done
	// select arm would make the wait run the full 400ms and the elapsed
	// bound below would fail.
	c.SetBackoffFunc(FixedBackoff(400 * time.Millisecond)).
		SetRetryCount(3).
		AddRetryCondition(retry12RetryOn5xx).
		OnRetry(func(context.Context, *Request, *Response, error, int) {
			onRetryCalls.Add(1)
		}).
		OnError(func(_ context.Context, _ *Request, _ *Response, err error) {
			onErrorCalls.Add(1)
			onErrorErr = err
		})
	t.Cleanup(retry12ReleaseIdleConns)

	// Cancel ~80ms after the first response was served: the engine has
	// entered the 400ms backoff select by then (it reaches the wait within
	// microseconds of the response), so this reproduces "cancelled during
	// the backoff wait" without a same-goroutine race — a cancel landing
	// earlier would hit the step-12 "ctx 未过期" retry cap instead.
	go func() {
		select {
		case <-firstServed:
		case <-time.After(5 * time.Second):
			return
		}
		time.Sleep(80 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	_, err := c.R().SetContext(ctx).Get("/")
	elapsed := time.Since(start)

	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled, "the cancellation MUST surface as context.Canceled")
	assert.Zero(t, onRetryCalls.Load(),
		"HK-005 MUST NOT fire when the ctx dies during the backoff wait")
	assert.Equal(t, int32(1), onErrorCalls.Load(), "HK-003 MUST fire exactly once")
	assert.ErrorIs(t, onErrorErr, context.Canceled, "HK-003 receives context.Canceled")
	assert.Less(t, elapsed, 300*time.Millisecond,
		"the cancelled ctx MUST cut the 400ms backoff short instead of being waited out")
	assert.Equal(t, int32(1), hits.Load(), "only the first attempt reached the wire")
}

// TestRetry_CtxCancelledDuringLoop_StopsAndCloses is T-68: round 1 fails and
// enters the retry path, round 2 is in flight when the ctx is cancelled →
// the engine MUST stop retrying immediately, HK-005 MUST NOT fire again, the
// response bodies MUST be closed and context.Canceled MUST be returned
// (hook spec §4.1.1, §5.4.6 "ctx 取消即关").
func TestRetry_CtxCancelledDuringLoop_StopsAndCloses(t *testing.T) {
	var hits atomic.Int32
	var once sync.Once
	secondArrived := make(chan struct{})
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("fault"))
			return
		}
		once.Do(func() { close(secondArrived) })
		// Hang until the client-side cancellation tears the connection
		// down, which cancels the server-side request context.
		<-r.Context().Done()
	})

	rec := &retry12BodyRecorder{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var onRetryCalls, onErrorCalls atomic.Int32
	var onErrorErr error
	c := newTestClient(t, srv)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(3).
		AddRetryCondition(func(_ context.Context, _ *Request, resp *Response, err error) bool {
			return err != nil || (resp != nil && resp.StatusCode() >= 500)
		}).
		OnRetry(func(context.Context, *Request, *Response, error, int) {
			onRetryCalls.Add(1)
		}).
		OnError(func(_ context.Context, _ *Request, _ *Response, err error) {
			onErrorCalls.Add(1)
			onErrorErr = err
		}).
		WrapTransport(rec.wrapper())
	t.Cleanup(retry12ReleaseIdleConns)

	errCh := make(chan error, 1)
	go func() {
		_, err := c.R().SetContext(ctx).Get("/hang")
		errCh <- err
	}()

	select {
	case <-secondArrived:
	case <-time.After(5 * time.Second):
		t.Fatal("the second attempt never reached the server")
	}
	cancel()

	select {
	case err := <-errCh:
		require.Error(t, err)
		assert.ErrorIs(t, err, context.Canceled,
			"the in-flight cancellation MUST surface as context.Canceled")
	case <-time.After(2 * time.Second):
		t.Fatal("Do did not stop immediately after the context cancellation")
	}

	assert.Equal(t, int32(2), hits.Load(),
		"attempt 2 was in flight when the ctx died; attempt 3 MUST NOT be sent")
	assert.Equal(t, int32(1), onRetryCalls.Load(),
		"HK-005 fired for the first retry only and MUST NOT fire again after the cancellation")
	assert.Equal(t, int32(1), onErrorCalls.Load(), "HK-003 fires exactly once")
	assert.ErrorIs(t, onErrorErr, context.Canceled)

	bodies := rec.snapshot()
	require.NotEmpty(t, bodies, "round 1 produced a tracked response body")
	for i, tr := range bodies {
		assert.GreaterOrEqual(t, tr.closes.Load(), int32(1),
			"response body %d MUST be closed before Do returns (§5.4.6)", i+1)
	}
}

// TestRetry_DecoderSwitchOnContentTypeChange is T-69: round 1 answers
// application/json (5xx), round 2 answers text/plain (2xx). Per hook spec
// §5.1.2 step 14b (P1-2) the decode stage runs ONCE, after the retry loop
// exits, on the FINAL response — so HK-009 selects the decoder by round 2's
// (text/plain) Content-Type and the retried round 1 (application/json, 5xx) is
// never decoded. The final Result() MUST be produced by round 2's decoder
// (hook spec §6.3.5, §4.1.1).
func TestRetry_DecoderSwitchOnContentTypeChange(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		if hits.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"code":500}`))
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("plain-ok"))
	})

	var jsonCalls, textCalls atomic.Int32
	c := newTestClient(t, srv)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(1).
		AddRetryCondition(retry12RetryOn5xx).
		SetDecoder("application/json", DecoderFunc(func(r io.Reader, v any) error {
			jsonCalls.Add(1)
			return json.NewDecoder(r).Decode(v)
		})).
		SetDecoder("text/plain", DecoderFunc(func(r io.Reader, v any) error {
			textCalls.Add(1)
			b, err := io.ReadAll(r)
			if err != nil {
				return err
			}
			if p, ok := v.(*string); ok {
				*p = "decoded:" + string(b)
			}
			return nil
		}))
	t.Cleanup(retry12ReleaseIdleConns)

	var out string
	resp, err := c.R().SetResult(&out).Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, int32(2), hits.Load())

	assert.Equal(t, "decoded:plain-ok", out,
		"the final Result() MUST be produced by round 2's (text/plain) decoder")
	assert.Equal(t, int32(1), textCalls.Load(),
		"HK-009 ran once on the final response, selecting the decoder by its (text/plain) Content-Type")
	assert.Zero(t, jsonCalls.Load(),
		"P1-2 (§5.1.2 step 14b): decode runs once AFTER the loop on the final 200 response; the retried 5xx round (application/json) is never decoded, so the json decoder is never called")
}

// TestRetry_SetErrorNotPollutedByRetriedRounds is the P1-2 regression pinned
// per the L5 spec-review re-review guidance ("补钉住测试: SetError+重试交互").
// Scenario (the report's computed evidence): SetResult + SetError bound,
// SetRetryCount(2), server answers 500 / 500 / 200. Because the decode stage
// now runs ONCE after the retry loop on the FINAL response (hook spec §5.1.2
// step 14b, §4.1.1 HK-011 idempotency), the retried 5xx rounds MUST NOT be
// decoded at all: the SetError target stays untouched (the old per-attempt
// decode wrote {"code":500} into it and it survived the eventual success), the
// JSON decoder is never invoked for the 5xx bodies, and the final 200 decodes
// into SetResult exactly once. HK-011 fires exactly once for the logical
// request.
func TestRetry_SetErrorNotPollutedByRetriedRounds(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		n := hits.Add(1)
		if n <= 2 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"code":500}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"code":200}`))
	})

	var jsonCalls atomic.Int32
	var hk011Calls atomic.Int32
	c := newTestClient(t, srv)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(2).
		AddRetryCondition(retry12RetryOn5xx).
		SetDecoder("application/json", DecoderFunc(func(r io.Reader, v any) error {
			jsonCalls.Add(1)
			return json.NewDecoder(r).Decode(v)
		})).
		OnAfterDecode(func(context.Context, *Request, *Response, any, error) {
			hk011Calls.Add(1)
		})
	t.Cleanup(retry12ReleaseIdleConns)

	type payload struct {
		Code int `json:"code"`
	}
	var result, errTarget payload
	resp, err := c.R().SetResult(&result).SetError(&errTarget).Get("/")
	require.NoError(t, err, "the final 200 response is a success")
	require.NotNil(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, int32(3), hits.Load(), "500/500/200 → three attempts")

	// The core P1-2 assertions: the retried 5xx rounds were never decoded.
	assert.Equal(t, payload{Code: 200}, result,
		"the final 200 response decoded into SetResult exactly once")
	assert.Equal(t, payload{}, errTarget,
		"P1-2 (§5.1.2 step 14b): the retried 500 rounds MUST NOT pollute the SetError target — decode runs once on the final response only")
	assert.Equal(t, int32(1), jsonCalls.Load(),
		"HK-009 decoded exactly once (the final 200), never the two retried 5xx bodies")
	assert.Equal(t, int32(1), hk011Calls.Load(),
		"§4.1.1 HK-011 idempotency: OnAfterDecode fires exactly once per logical request, not per attempt")
}

// TestRetry_HK004_ObservesUndecodedResponse pins the P1-2 fix for the HK-004
// slot exposure (the spec-review's computed evidence was "HK-004 observed
// non-nil Result()/Error()"; hook spec §4.2.3 HK-004 row: Result()/Error() =
// nil; §5.1.2 step 12 precedes step 14b). Because decode now runs once AFTER
// the retry loop, an HK-004 condition evaluated inside the loop observes an
// UNDECODED response: resp.Result()/resp.Error() read nil (the resp.decoded
// gate of D-32 stays unset until the post-loop decode), even when SetResult is
// bound and the response is a decodable 2xx. After Do returns, the post-loop
// decode has populated the target.
func TestRetry_HK004_ObservesUndecodedResponse(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"n":7}`))
	})
	c := newTestClient(t, srv)

	var condCalls atomic.Int32
	var resultInCond, errorInCond any = "unset", "unset"
	c.AddRetryCondition(func(_ context.Context, _ *Request, resp *Response, _ error) bool {
		condCalls.Add(1)
		resultInCond = resp.Result() // MUST read nil: the post-loop decode has not run yet
		errorInCond = resp.Error()
		return false // no retry
	})
	t.Cleanup(retry12ReleaseIdleConns)

	type payload struct {
		N int `json:"n"`
	}
	var target payload
	resp, err := c.R().SetResult(&target).Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.Equal(t, int32(1), condCalls.Load(), "HK-004 evaluated once")
	assert.Nil(t, resultInCond,
		"§4.2.3/§5.1.2 step 12: HK-004 observes the UNDECODED response — Result() is nil before the post-loop decode (P1-2)")
	assert.Nil(t, errorInCond,
		"§4.2.3: HK-004 observes nil Error() too (D-32 decoded gate unset until step 14b)")
	assert.Equal(t, 7, target.N, "the post-loop decode still populates SetResult after the loop exits")
	assert.NotNil(t, resp.Result(), "Result() is non-nil after Do returns (resp.decoded set by the post-loop decode)")
}

// TestRetry_BodyReplayViaGetBody is T-70: with a replayable body and two
// retries every wire round MUST send byte-identical bytes (the engine
// replays through the GetBody closure, hook spec §5.4.4); and when HK-010
// replaces the Body without a GetBody the engine MUST log the invariant
// violation via logr.Error and MUST NOT retry the request (§5.4.4, §3.2.4,
// T-45 semantics).
func TestRetry_BodyReplayViaGetBody(t *testing.T) {
	t.Run("wire bytes identical across two retries", func(t *testing.T) {
		var mu sync.Mutex
		var wireBodies [][]byte
		var hits int
		srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			wireBodies = append(wireBodies, b)
			hits++
			n := hits
			mu.Unlock()
			if n <= 2 {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
		})

		c := newTestClient(t, srv)
		c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
			SetRetryCount(2).
			AddRetryCondition(retry12RetryOn5xx)
		t.Cleanup(retry12ReleaseIdleConns)

		payload := []byte("replay-payload-bytes")
		resp, err := c.R().SetBody(payload).Post("/")
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Equal(t, http.StatusOK, resp.StatusCode())

		mu.Lock()
		defer mu.Unlock()
		require.Len(t, wireBodies, 3, "two retries → three wire rounds")
		for i, b := range wireBodies {
			assert.Equal(t, payload, b,
				"round %d MUST send byte-identical bytes (GetBody replay, §5.4.4)", i+1)
		}
	})

	t.Run("HK-010 body override without GetBody logs and disables retry", func(t *testing.T) {
		var hits atomic.Int32
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		})

		sink := &retry12LogSink{}
		c := newTestClient(t, srv)
		c.logger = logr.New(sink)
		c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
			SetRetryCount(2).
			AddRetryCondition(retry12RetryOn5xx).
			OnRequestBuilt(func(_ context.Context, httpReq *http.Request) error {
				httpReq.Body = io.NopCloser(bytes.NewReader([]byte("injected")))
				httpReq.ContentLength = int64(len("injected"))
				httpReq.GetBody = nil // naive override: no replay closure
				return nil
			})
		t.Cleanup(retry12ReleaseIdleConns)

		resp, err := c.R().Get("/")
		require.NoError(t, err,
			"disabling the retry leaves the plain 500 as the final response (no errorOnNon2xx)")
		require.NotNil(t, resp)
		assert.Equal(t, http.StatusInternalServerError, resp.StatusCode())
		assert.Equal(t, int32(1), hits.Load(),
			"the request MUST NOT be retried after the Body/GetBody invariant violation (§5.4.4)")
		assert.GreaterOrEqual(t, sink.countErrors(), 1,
			"the violation MUST be recorded via logr.Error (§5.4.4 detection rule (a))")
	})
}

// TestRetry_ConditionPanic_NoMainFlowImpact is T-71: the second of three
// HK-004 predicates panics → that condition counts as false, the remaining
// predicates still participate in the OR (the third one drives the retry),
// the main-flow original error MUST stay unchanged and Do() MUST NOT panic
// (hook spec §4.1.1, §4.3.3). Distinct from hook_test.go T-14, which pins
// the no-retry shape (all predicates false) and the HK-006 payload.
func TestRetry_ConditionPanic_NoMainFlowImpact(t *testing.T) {
	rt, calls := retry12SyntheticRT(-1) // every RoundTrip fails
	c := New().SetBaseURL(retry12ProbeURL).SetTransport(rt)

	firstCalls, thirdCalls := 0, 0
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(1).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			firstCalls++
			return false
		}).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			panic("retry12-cond-boom")
		}).
		AddRetryCondition(func(_ context.Context, _ *Request, _ *Response, err error) bool {
			thirdCalls++
			return err != nil
		})

	// Do() MUST NOT panic: the engine recover-guards every predicate.
	_, err := c.R().Get("/x")
	require.Error(t, err)
	assert.ErrorIs(t, err, errRetry12Transport,
		"the main-flow original error MUST survive unchanged — the predicate panic MUST NOT replace or mask it")
	assert.Equal(t, int32(2), calls.Load(),
		"the third predicate (true) still drove the one retry: OR continues past the panicked-as-false condition")
	assert.Equal(t, 2, firstCalls, "the first predicate ran on both rounds")
	assert.Equal(t, 2, thirdCalls, "the third predicate ran on both rounds")
}

// TestRetry_CountBoundary_ZeroNegativeHuge is T-72: RetryCount=0 → exactly
// one attempt; RetryCount<0 → normalized to 0 (never an infinite loop);
// RetryCount=math.MaxInt → terminated by the first success (no OOM, no dead
// loop), with a total-timeout safety net for the ctx-deadline arm
// (hook spec §4.1.1, §5.3). The final subtest pins the task-card addition:
// an exhausted budget with a failing last attempt MUST satisfy both
// errors.Is checks — ErrRetryExhausted (14-testing T-156) and the underlying
// cause (11-api §7.4 rule 1).
func TestRetry_CountBoundary_ZeroNegativeHuge(t *testing.T) {
	newClient := func(rt http.RoundTripper) *Client {
		return New().SetBaseURL(retry12ProbeURL).
			SetTransport(rt).
			SetBackoffFunc(FixedBackoff(time.Millisecond)).
			SetTotalTimeout(10 * time.Second). // safety net: the MaxInt case MUST terminate long before this
			AddRetryCondition(func(_ context.Context, _ *Request, _ *Response, err error) bool {
				return err != nil
			})
	}

	t.Run("zero means exactly one attempt", func(t *testing.T) {
		rt, calls := retry12SyntheticRT(-1)
		c := newClient(rt).SetRetryCount(0)

		_, err := c.R().Get("/x")
		require.Error(t, err)
		assert.ErrorIs(t, err, errRetry12Transport)
		assert.Equal(t, int32(1), calls.Load(),
			"RetryCount=0 → exactly one attempt; HK-004 MUST NOT cause a retry")
	})

	t.Run("negative normalizes to zero", func(t *testing.T) {
		rt, calls := retry12SyntheticRT(-1)
		c := newClient(rt).SetRetryCount(-3)

		_, err := c.R().Get("/x")
		require.Error(t, err)
		assert.ErrorIs(t, err, errRetry12Transport)
		assert.Equal(t, int32(1), calls.Load(),
			"RetryCount<0 MUST be normalized to 0 — never an infinite loop")
	})

	t.Run("MaxInt terminates on first success", func(t *testing.T) {
		rt, calls := retry12SyntheticRT(1) // fail once, then 200
		c := newClient(rt).SetRetryCount(math.MaxInt)

		start := time.Now()
		resp, err := c.R().Get("/x")
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, http.StatusOK, resp.StatusCode())
		assert.Equal(t, int32(2), calls.Load(),
			"the huge budget MUST be terminated by the first success — no OOM, no dead loop")
		assert.Less(t, time.Since(start), 5*time.Second)
	})

	t.Run("exhaustion wraps ErrRetryExhausted and keeps the cause", func(t *testing.T) {
		rt, calls := retry12SyntheticRT(-1)
		c := newClient(rt).SetRetryCount(1)

		_, err := c.R().Get("/x")
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrRetryExhausted,
			"an exhausted budget with a failing last attempt MUST report ErrRetryExhausted (14-testing T-156)")
		assert.ErrorIs(t, err, errRetry12Transport,
			"the %w chain MUST preserve the underlying cause (11-api §7.4 rule 1)")
		assert.Equal(t, int32(2), calls.Load(), "1 initial attempt + 1 retry")
	})
}

// TestRetry_ConcurrentRace is T-73: 100 goroutines share one Client (with
// counting Client-level HK-004/HK-005 hooks) and each logical request fails
// exactly once before succeeding → go test -race MUST stay clean and the
// per-request attempt accounting MUST stay independent (hook spec §5.2,
// §6.1.3). Every request performs exactly 2 attempts, so HK-004 runs 200
// times and HK-005 exactly 100 times, each with attempt==1.
func TestRetry_ConcurrentRace(t *testing.T) {
	var mu sync.Mutex
	hitsByID := make(map[string]int)
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Req-ID")
		mu.Lock()
		hitsByID[id]++
		n := hitsByID[id]
		mu.Unlock()
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	var condCalls, retryCalls, attemptSum atomic.Int64
	c := newTestClient(t, srv)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(1).
		AddRetryCondition(func(_ context.Context, _ *Request, resp *Response, err error) bool {
			condCalls.Add(1)
			return err != nil || (resp != nil && resp.StatusCode() >= 500)
		}).
		OnRetry(func(_ context.Context, _ *Request, _ *Response, _ error, attempt int) {
			retryCalls.Add(1)
			attemptSum.Add(int64(attempt))
		})
	t.Cleanup(retry12ReleaseIdleConns)

	const workers = 100
	var wg sync.WaitGroup
	errs := make([]error, workers)
	codes := make([]int, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			resp, err := c.R().SetHeader("X-Req-ID", strconv.Itoa(i)).Get("/")
			errs[i] = err
			if resp != nil {
				codes[i] = resp.StatusCode()
			}
		}(i)
	}
	wg.Wait()

	for i := 0; i < workers; i++ {
		require.NoError(t, errs[i], "worker %d", i)
		assert.Equal(t, http.StatusOK, codes[i], "worker %d", i)
	}

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, hitsByID, workers, "every logical request reached the server")
	for id, n := range hitsByID {
		assert.Equal(t, 2, n,
			"request %s: exactly one fault + one retry — attempt accounting is per logical request", id)
	}
	assert.Equal(t, int64(2*workers), condCalls.Load(), "HK-004 evaluated once per attempt")
	assert.Equal(t, int64(workers), retryCalls.Load(),
		"HK-005 fired exactly once per logical request — no cross-request interference")
	assert.Equal(t, int64(workers), attemptSum.Load(),
		"every HK-005 saw attempt==1: per-request counters stayed independent")
}

// TestTimeout_TotalTimeout_SpansRetries is T-158 (14-testing §3.2.7,
// deferred here by timeout_test.go): SetTotalTimeout(100ms) with
// retryCount=5 and ~50ms per round MUST cascade-cancel the remaining
// attempts at ~100ms — fewer than 6 attempts reach the wire (11-api §8.4:
// "totalTimeout 到期 → 所有后续 attempt 立即失败（ctx 级联取消）").
func TestTimeout_TotalTimeout_SpansRetries(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		// §4.2 slow-response fault: 50ms per round; the request-context arm
		// lets the handler return as soon as the cascade closes the
		// connection.
		select {
		case <-time.After(50 * time.Millisecond):
			w.WriteHeader(http.StatusInternalServerError)
		case <-r.Context().Done():
		}
	})

	c := newTestClient(t, srv)
	c.SetTotalTimeout(100 * time.Millisecond).
		SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(5).
		AddRetryCondition(retry12RetryOn5xx)
	t.Cleanup(retry12ReleaseIdleConns)

	start := time.Now()
	_, err := c.R().Get("/")
	elapsed := time.Since(start)

	n := int(hits.Load())
	assert.GreaterOrEqual(t, n, 1, "at least the first attempt ran")
	assert.Less(t, n, 6,
		"the total timeout MUST cut the budget short: attempt < 6 (an uncascaded run would serve all 6)")
	assert.GreaterOrEqual(t, elapsed, 90*time.Millisecond,
		"termination happens at ~the 100ms total-timeout mark, never before")
	assert.Less(t, elapsed, 400*time.Millisecond,
		"the cascade MUST end the loop around 100ms (tolerance band, TP4)")
	if err != nil {
		// Boundary race: when the deadline lands between attempts the
		// final 500 response may be returned with a nil error (§5.1.2
		// step 14); when it lands mid-attempt or mid-backoff the error
		// MUST be the deadline (11-api §8.3 item 3, §8.4).
		assert.ErrorIs(t, err, context.DeadlineExceeded,
			"the cascade cancellation MUST surface as context.DeadlineExceeded")
	}
}

// TestTimeout_RetryTimeout_CapsBackoff is T-159 (14-testing §3.2.7,
// deferred here by timeout_test.go): SetRetryTimeout caps the actual backoff
// wait — a 200ms computed backoff collapses to ≤ 20ms. Per the task card the
// Retry-After precedence rule is pinned too: the wait is
// max(Retry-After, backoff) (15-eco §2.3) and that max is still subject to
// the retryTimeout cap. Waits are measured server-side (response written →
// retry arrival) with tolerance bands that separate capped (~20ms) from
// uncapped (≥200ms / ≥1s) behavior.
func TestTimeout_RetryTimeout_CapsBackoff(t *testing.T) {
	t.Run("caps the computed backoff", func(t *testing.T) {
		wait := retry12MeasureRetryWait(t, "", 200*time.Millisecond, 20*time.Millisecond)
		assert.Less(t, wait, 150*time.Millisecond,
			"the actual wait MUST be ≤ 20ms (+tolerance); uncapped it would measure ≥ 200ms")
	})

	t.Run("retry-after takes precedence over a smaller backoff", func(t *testing.T) {
		wait := retry12MeasureRetryWait(t, "1", 10*time.Millisecond, 0)
		assert.GreaterOrEqual(t, wait, 950*time.Millisecond,
			"max(Retry-After=1s, backoff=10ms) = 1s (15-eco §2.3)")
		assert.Less(t, wait, 1800*time.Millisecond, "and not much more than the 1s hint")
	})

	t.Run("retryTimeout caps the retry-after precedence", func(t *testing.T) {
		wait := retry12MeasureRetryWait(t, "1", 10*time.Millisecond, 20*time.Millisecond)
		assert.Less(t, wait, 150*time.Millisecond,
			"the max(Retry-After, backoff) result is still subject to the retryTimeout cap")
	})
}
