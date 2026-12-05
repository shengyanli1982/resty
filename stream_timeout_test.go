package resty

// Streaming-mode timeout contract tests (P0 streaming-timeout fix + the
// companion I6 drain-ordering fix).
//
// Assertion SSOT: 12-perf §3.1 exit-path table (streaming row: the engine
// MUST NOT close — nor, per the P0 fix, MUST NOT invalidate via context
// cancellation — the handed-off RawBody), 04-conv F08 (RawBody ownership
// transfer to the caller), 11-api §8.3/§8.4 (timeout context layering: the
// WithTimeout deadline semantics are PRESERVED — the budget now covers the
// whole read window until the user closes the body), hook spec §5.4.4/§5.4.6
// (pre-retry drain & connection reuse) and §5.1.2 step 13a (the drain runs
// under the LIVE attempt context, I6).
//
// The defect being pinned: net/http binds resp.Body readability to the wire
// request's context; the engine used to cancel the attempt/total timeout
// contexts before execute returned, silently truncating every streaming
// RawBody read (partial data, err == nil, status 200). The fix transfers the
// CancelFuncs onto the Response and fires them from the wrapped RawBody's
// Close (heldCancelBody).
//
// Wave-local helpers carry the stc prefix (task card G-04: parallel test
// waves write into this same package).

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stcChunkDelay is the pause between the two chunks written by
// stcSlowStreamHandler: long enough for the body read to straddle execute's
// return (the P0 truncation window), short enough to stay far inside the
// generous timeouts of the readable-body pins.
const stcChunkDelay = 300 * time.Millisecond

// stcFirstChunk/stcSecondChunk/stcFullPayload compose the streaming payload
// (the audit-probe V1~V4 shape: a 24-byte body delivered in two flushed
// chunks — a canceled request context truncates the read after the first).
const (
	stcFirstChunk  = "first-chunk;"
	stcSecondChunk = "second-chunk"
	stcFullPayload = stcFirstChunk + stcSecondChunk
)

// stcSlowStreamHandler writes stcFullPayload in two chunks separated by
// stcChunkDelay, flushing each so the client observes the gap.
func stcSlowStreamHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, stcFirstChunk)
	w.(http.Flusher).Flush()
	time.Sleep(stcChunkDelay)
	_, _ = io.WriteString(w, stcSecondChunk)
	w.(http.Flusher).Flush()
}

// stcRetryState serves the streaming-retry shape: call 1 is a small 500
// (drainable by the pre-retry drain, hook spec §5.4.4), every later call is
// the slow 200 stream. It records the per-call client RemoteAddr so the I6
// connection-reuse pin can compare the attempts' connections.
type stcRetryState struct {
	mu      sync.Mutex
	hits    int
	remotes []string
}

// handler is the httptest handler driving the state.
func (s *stcRetryState) handler(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.hits++
	n := s.hits
	s.remotes = append(s.remotes, r.RemoteAddr)
	s.mu.Unlock()
	if n == 1 {
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "fault-1")
		return
	}
	stcSlowStreamHandler(w, r)
}

// attempts returns how many requests have been served so far.
func (s *stcRetryState) attempts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hits
}

// remoteAddrs returns a copy of the recorded per-call client addresses.
func (s *stcRetryState) remoteAddrs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.remotes...)
}

// stcRetryOn5xx is the HK-004 predicate retrying on 5xx responses.
func stcRetryOn5xx(_ context.Context, _ *Request, resp *Response, _ error) bool {
	return resp != nil && resp.StatusCode() >= 500
}

// TestStream_ClientTimeout_BodyFullyReadable is pin 1 (audit probe V1
// shape): streaming mode + a generous Client.SetTimeout (the per-attempt
// requestTimeout layer) → the handed-off RawBody MUST stay readable across
// the whole chunked response. Before the fix the attempt cancel fired inside
// executeWithRetry and the read died with context.Canceled after the first
// flushed chunk (12-perf §3.1 streaming row, 04-conv F08).
func TestStream_ClientTimeout_BodyFullyReadable(t *testing.T) {
	srv := newTestServer(t, stcSlowStreamHandler)
	c := newTestClient(t, srv)
	c.SetTimeout(10 * time.Second)

	resp, err := c.R().SetDoNotParseResponse(true).Get("/stream")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	body := resp.RawBody()
	require.NotNil(t, body)
	defer func() { _ = body.Close() }()
	data, rerr := io.ReadAll(body)
	require.NoError(t, rerr,
		"the handed-off streaming body MUST stay readable under Client.SetTimeout (P0 cancel-ownership transfer)")
	assert.Equal(t, stcFullPayload, string(data), "the full two-chunk payload MUST arrive")
}

// TestStream_TotalTimeout_BodyFullyReadable is pin 2 (audit probe V2
// shape): the total-timeout layer's cancel (execute's deferred cancelTotal)
// MUST also be transferred to the streaming response instead of firing at
// execute's return (11-api §8.4, 12-perf §3.1).
func TestStream_TotalTimeout_BodyFullyReadable(t *testing.T) {
	srv := newTestServer(t, stcSlowStreamHandler)
	c := newTestClient(t, srv)
	c.SetTotalTimeout(10 * time.Second)

	resp, err := c.R().SetDoNotParseResponse(true).Get("/stream")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	body := resp.RawBody()
	require.NotNil(t, body)
	defer func() { _ = body.Close() }()
	data, rerr := io.ReadAll(body)
	require.NoError(t, rerr,
		"the handed-off streaming body MUST stay readable under SetTotalTimeout (P0 cancel-ownership transfer)")
	assert.Equal(t, stcFullPayload, string(data), "the full two-chunk payload MUST arrive")
}

// TestStream_RequestTimeout_BodyFullyReadable is pin 3 (audit probe V4
// shape): the request-level SetTimeout override layers the same per-attempt
// budget and MUST receive the same transfer treatment (11-api §3.4/§8.3).
func TestStream_RequestTimeout_BodyFullyReadable(t *testing.T) {
	srv := newTestServer(t, stcSlowStreamHandler)
	c := newTestClient(t, srv)

	resp, err := c.R().
		SetDoNotParseResponse(true).
		SetTimeout(10 * time.Second).
		Get("/stream")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	body := resp.RawBody()
	require.NotNil(t, body)
	defer func() { _ = body.Close() }()
	data, rerr := io.ReadAll(body)
	require.NoError(t, rerr,
		"the handed-off streaming body MUST stay readable under Request.SetTimeout (P0 cancel-ownership transfer)")
	assert.Equal(t, stcFullPayload, string(data), "the full two-chunk payload MUST arrive")
}

// TestStream_ShortTimeout_DeadlineDuringRead is pin 4: the WithTimeout
// deadline semantics are PRESERVED by the transfer (11-api §8.4) — the
// budget now covers the whole read window, so a 100ms timeout against the
// 300ms chunk gap expires MID-READ with context.DeadlineExceeded after the
// first chunk arrived. Before the fix the read died immediately with
// context.Canceled (the engine's own cancel, not the deadline).
func TestStream_ShortTimeout_DeadlineDuringRead(t *testing.T) {
	srv := newTestServer(t, stcSlowStreamHandler)
	c := newTestClient(t, srv)
	c.SetTimeout(100 * time.Millisecond)

	resp, err := c.R().SetDoNotParseResponse(true).Get("/stream")
	require.NoError(t, err, "the response headers arrive far inside the 100ms budget")
	require.Equal(t, http.StatusOK, resp.StatusCode())

	body := resp.RawBody()
	require.NotNil(t, body)
	defer func() { _ = body.Close() }()
	data, rerr := io.ReadAll(body)
	require.Error(t, rerr,
		"the 100ms budget MUST expire while the read waits for the second chunk (deadline semantics preserved)")
	assert.True(t, errors.Is(rerr, context.DeadlineExceeded),
		"the mid-read expiry MUST surface as context.DeadlineExceeded, got %v", rerr)
	assert.Equal(t, stcFirstChunk, string(data),
		"the bytes flushed before the deadline MUST have been read")
}

// TestStream_RawBodyClose_ReleasesHeldCancels is pin 5: closing the
// handed-off RawBody MUST fire the transferred CancelFuncs (both layers).
// The observable is the wire request's context — net/http keeps the request
// on the response (resp.Request), and the held cancels cancel exactly the
// context chain that request carries, so wireCtx.Err() flips from nil to
// context.Canceled at Close. Each subtest isolates one timeout layer: with
// only the total layer armed, cancelAttempt is the noop passthrough, so the
// observed cancellation can only come from the transferred cancelTotal.
func TestStream_RawBodyClose_ReleasesHeldCancels(t *testing.T) {
	steps := func(t *testing.T, r *Request) {
		t.Helper()
		resp, err := r.SetDoNotParseResponse(true).Get("/stream")
		require.NoError(t, err)

		raw := resp.RawResponse()
		require.NotNil(t, raw)
		require.NotNil(t, raw.Request, "net/http keeps the wire request on the response")
		wireCtx := raw.Request.Context()
		assert.NoError(t, wireCtx.Err(),
			"the timeout ctx MUST stay live after execute returned — the user is about to read the body")

		body := resp.RawBody()
		require.NotNil(t, body)
		data, rerr := io.ReadAll(body)
		require.NoError(t, rerr)
		require.Equal(t, stcFullPayload, string(data))
		assert.NoError(t, wireCtx.Err(), "still live after the full read: only Close releases the held cancels")

		require.NoError(t, body.Close())
		assert.ErrorIs(t, wireCtx.Err(), context.Canceled,
			"RawBody.Close MUST fire the held CancelFuncs (cancel-ownership transfer, 04-conv F08)")
	}

	t.Run("attempt timeout layer (Client.SetTimeout)", func(t *testing.T) {
		srv := newTestServer(t, stcSlowStreamHandler)
		c := newTestClient(t, srv)
		c.SetTimeout(10 * time.Second)
		steps(t, c.R())
	})

	t.Run("total timeout layer (SetTotalTimeout)", func(t *testing.T) {
		srv := newTestServer(t, stcSlowStreamHandler)
		c := newTestClient(t, srv)
		c.SetTotalTimeout(10 * time.Second)
		steps(t, c.R())
	})
}

// TestStream_Retry_IntermediateDrainedFinalTransferred is pin 6: streaming +
// retry (HK-004 hits the 500) — the intermediate streaming response is
// discarded, so the retry loop stays its ONLY closer: it MUST be fully
// drained and closed before HK-005 fires (hook spec §5.4.4, §5.1.2 step
// 13a), while the FINAL streaming response MUST survive the loop with its
// attempt cancel transferred and stay readable to the end. Runs under the
// package-wide goleak guard (leak_test.go TestMain): an unclosed intermediate
// body or a leaked timer goroutine fails the suite.
func TestStream_Retry_IntermediateDrainedFinalTransferred(t *testing.T) {
	st := &stcRetryState{}
	srv := newTestServer(t, st.handler)

	rec := &retry12BodyRecorder{}
	var drainedAtHook atomic.Int64
	c := newTestClient(t, srv)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(1).
		AddRetryCondition(stcRetryOn5xx).
		SetTimeout(10 * time.Second).
		WrapTransport(rec.wrapper()).
		OnRetry(func(context.Context, *Request, *Response, error, int) {
			// HK-005 fires after step 13a (drain → cancel → backoff → wait):
			// the intermediate body MUST already be fully drained here.
			if bodies := rec.snapshot(); len(bodies) > 0 {
				drainedAtHook.Store(bodies[0].reads.Load())
			}
		})

	resp, err := c.R().SetDoNotParseResponse(true).Get("/stream")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	body := resp.RawBody()
	require.NotNil(t, body)
	data, rerr := io.ReadAll(body)
	require.NoError(t, rerr,
		"the FINAL streaming body MUST survive the retry path (P0 cancel-ownership transfer)")
	assert.Equal(t, stcFullPayload, string(data))
	require.NoError(t, body.Close())

	assert.Equal(t, 2, st.attempts(), "one retry → two wire rounds")

	bodies := rec.snapshot()
	require.Len(t, bodies, 2, "one tracked body per attempt")
	assert.GreaterOrEqual(t, bodies[0].closes.Load(), int32(1),
		"the discarded intermediate streaming body MUST be closed by the loop (hook spec §5.4.4: the only closer)")
	assert.GreaterOrEqual(t, drainedAtHook.Load(), int64(len("fault-1")),
		"the intermediate body MUST be fully drained BEFORE HK-005 fires (step 13a)")
	assert.GreaterOrEqual(t, bodies[1].closes.Load(), int32(1),
		"the final body MUST be closed through the handed-off RawBody wrapper")
}

// TestStream_Retry_ConnectionReuseRestored is pin 7 (I6): the pre-retry
// drain MUST run under the LIVE attempt context — cancelAttempt moved AFTER
// step 13a — so the drained streaming connection returns to the pool and
// the retry round reuses it. Before the fix the drain ran on an already
// canceled context, could not consume the body, and the transport destroyed
// the connection: streaming retries NEVER reused connections. Evidence:
// GotConn.Reused via TraceInfo plus the identical server-side RemoteAddr
// across both attempts (the T-142 pattern). A real timeout layer is armed on
// purpose: without it cancelAttempt is the noop passthrough and the ordering
// bug is unobservable.
func TestStream_Retry_ConnectionReuseRestored(t *testing.T) {
	st := &stcRetryState{}
	srv := newTestServer(t, st.handler)

	c := newTestClient(t, srv)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(1).
		AddRetryCondition(stcRetryOn5xx).
		SetTimeout(10 * time.Second)

	resp, err := c.R().SetDoNotParseResponse(true).EnableTraceInfo().Get("/stream")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	body := resp.RawBody()
	require.NotNil(t, body)
	_, rerr := io.ReadAll(body)
	require.NoError(t, rerr)
	require.NoError(t, body.Close())

	assert.Equal(t, 2, st.attempts(), "one retry → two wire rounds")
	ti := resp.TraceInfo()
	assert.True(t, ti.Reused,
		"I6: attempt 2 MUST reuse the drained connection (GotConn.Reused)")

	remotes := st.remoteAddrs()
	require.Len(t, remotes, 2, "two attempts reached the server")
	assert.Equal(t, remotes[0], remotes[1],
		"I6: both attempts MUST arrive on the same client connection (drain under the live ctx returned it to the pool)")
}

// TestStream_NoTimeout_BodyReadableUnwrapped is the control pin (audit probe
// V3 shape): streaming WITHOUT any timeout layer keeps working — the held
// cancels are then the noop passthroughs and the wrapped body reads exactly
// like the raw one (12-perf §6.2: no timer, no allocation on the disabled
// layers).
func TestStream_NoTimeout_BodyReadableUnwrapped(t *testing.T) {
	srv := newTestServer(t, stcSlowStreamHandler)
	c := newTestClient(t, srv)

	resp, err := c.R().SetDoNotParseResponse(true).Get("/stream")
	require.NoError(t, err)

	body := resp.RawBody()
	require.NotNil(t, body)
	defer func() { _ = body.Close() }()
	data, rerr := io.ReadAll(body)
	require.NoError(t, rerr)
	assert.Equal(t, stcFullPayload, string(data))
}

// TestStream_Retry_BackoffCancel_ReturnsHonestClosedBody is the P2-1 pin:
// streaming + retry, the total context canceled DURING the backoff wait.
// The loop already drained and closed the discarded attempt body (step
// 13a — the loop is the only closer of a discarded response, hook spec
// §5.4.4), so the dead-ctx return MUST hand that CLOSED body back
// unwrapped: heldCancelBody exists to keep a LIVE streaming body readable
// (the P0 fix), and wrapping a dead one would masquerade as a
// caller-owned live body — a state fork against the other streaming error
// paths (HK-002 short-circuit / retry exhaustion), whose bodies stay open
// and readable. The engine returns the ctx error, and the body keeps its
// loop-closed state (a read reports the closed-body error).
func TestStream_Retry_BackoffCancel_ReturnsHonestClosedBody(t *testing.T) {
	st := &stcRetryState{}
	srv := newTestServer(t, st.handler)

	c := newTestClient(t, srv)
	// A long backoff makes the wait the deterministic landing zone: the
	// cancellation goroutine fires well inside it.
	c.SetBackoffFunc(FixedBackoff(2 * time.Second)).
		SetRetryCount(1).
		AddRetryCondition(stcRetryOn5xx)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		// Land the cancellation inside the backoff wait: wait for the 500
		// attempt to be served — step 13a's synchronous drain of its 7-byte
		// body completes within the same window — then cancel long before
		// the 2s backoff elapses.
		deadline := time.Now().Add(5 * time.Second)
		for st.attempts() < 1 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	resp, err := c.R().SetDoNotParseResponse(true).SetContext(ctx).Get("/stream")
	require.Error(t, err, "the mid-backoff cancellation MUST surface as an error")
	assert.ErrorIs(t, err, context.Canceled,
		"P2-1: the raw ctx error is returned (T-35/T-68: HK-005 MUST NOT fire, the raw error travels)")

	raw := resp.RawResponse()
	require.NotNil(t, raw, "the discarded attempt's response envelope travels back to the caller")
	_, isHeld := raw.Body.(*heldCancelBody)
	assert.False(t, isHeld,
		"P2-1: a retry-loop-closed body MUST NOT be wrapped as a caller-owned live body on the cancel path")
	// The honest state: the loop's drainAndClose closed this body, so a
	// read reports the stdlib closed-body error instead of streaming data.
	_, rerr := io.ReadAll(raw.Body)
	assert.Error(t, rerr, "the body keeps its loop-closed state (honest, not live)")
}

// TestStream_HeldCancelSettlement_Allocs is the C1 allocation pin (ERC3 perf
// report §5): a streaming final response holds at most two cancels — the
// attempt cancel releaseAttemptCancel transfers and the total cancel
// execute's tail appends — so the first append pre-sizes the slice for that
// structural maximum (cap 2) and the tail's second append reslices in place
// instead of growing (the former cap 0→1→2 growth cost one extra allocation
// per streaming request, B11 flat evidence: retry.go releaseAttemptCancel +
// middleware.go execute tail). Semantics are unchanged — plain append
// amortization — and every retry exit settles the attempt cancel through the
// single helper at most once per logical request, so the slice never carries
// more than two entries. The measured settlement mirrors the engine pair
// exactly: transfer + tail append, then reset (nil) for the next run.
func TestStream_HeldCancelSettlement_Allocs(t *testing.T) {
	r := &Request{doNotParseResponse: true}
	resp := &Response{rawResponse: &http.Response{}}
	cancelAttempt := context.CancelFunc(func() {})
	cancelTotal := context.CancelFunc(func() {})

	allocs := testing.AllocsPerRun(100, func() {
		resp.heldCancel = nil
		releaseAttemptCancel(r, resp, cancelAttempt)
		resp.heldCancel = append(resp.heldCancel, cancelTotal)
	})
	require.Equal(t, float64(1), allocs,
		"the settlement MUST allocate exactly once (the pre-sized make); the tail append must reslice, not grow")
	require.Len(t, resp.heldCancel, 2,
		"the settlement holds the attempt cancel plus the total cancel")
}
