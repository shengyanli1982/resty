package resty

// Context helper unit tests (M1-14).
//
// Assertion SSOT: docs/design/14-testing-strategy.md §3.2.7 (T-161~T-164)
// and docs/design/11-api-design.md §8.2 (RequestIDFromContext /
// AttemptFromContext / StartedAtFromContext / ClientNameFromContext getter
// contracts) plus §8.1 (engine-injected values).
//
// Orchestrator decision D-21 (middleware.go injectRequestValues GoDoc):
// context value injection is conditional — it only runs when the client has
// a name, a non-discard logger, or debug enabled. M1 has no hooks yet, so
// these tests observe the request context with a custom RoundTripper
// (roundTripperFunc, transport.go) installed on httpClient.Transport and
// enable injection via SetName/SetDebug. D-21's observable equivalence is
// pinned by T-161's negative half: a zero-configuration client injects
// nothing and the getter still returns its documented fallback (""), so the
// gated injection is indistinguishable from unconditional injection through
// the public getters (11-api §8.2).
//
// T-162 scope note: the full "attempt = 1,2,3 across rounds" sequence needs
// the retry loop (retry.go executeWithRetry, wired into middleware.go in
// M2-08); the M1 observable subset is the 1-based first attempt.
// retry_test.go (M2-12) re-asserts the per-round progression.
//
// All requests here run through the synthetic RoundTripper: no network I/O,
// no idle connections, so no goleak cleanup is required in this file.

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ctxTestProbeURL is requested through the synthetic RoundTripper below. The
// reserved .invalid TLD (RFC 2606) never resolves — and no dial happens
// anyway because the RoundTripper is replaced — keeping the tests offline.
const ctxTestProbeURL = "http://ctx.invalid/probe"

// ctxTestCaptureContexts builds a RoundTripper that records the context of
// the request it sees and answers with a synthetic 200 OK, making the
// engine-injected context values observable (M1 substitute for the hook-side
// observation in 14-testing T-161~T-164). The send is non-blocking and only
// the first context is retained, so the RoundTripper can never deadlock or
// leak a goroutine.
func ctxTestCaptureContexts() (roundTripperFunc, <-chan context.Context) {
	captured := make(chan context.Context, 1)
	rt := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		select {
		case captured <- req.Context():
		default:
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
	return rt, captured
}

// TestContext_RequestID_NonEmpty is T-161: with injection enabled (a named
// client satisfies the D-21 gate), RequestIDFromContext MUST return a
// non-empty logical request ID from within the request context (11-api
// §8.2). The second half pins D-21's observable equivalence: a
// zero-configuration client injects nothing and the getter MUST fall back
// to "".
func TestContext_RequestID_NonEmpty(t *testing.T) {
	t.Run("named client carries a request ID", func(t *testing.T) {
		c := New().SetName("ctx-probe") // D-21 gate: a named client enables injection
		rt, captured := ctxTestCaptureContexts()
		c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
		c.httpClient.Transport = rt

		_, err := c.R().Get(ctxTestProbeURL)
		require.NoError(t, err)

		ctx := <-captured
		assert.NotEmpty(t, RequestIDFromContext(ctx),
			"11-api §8.2: the logical request ID MUST be non-empty")
	})

	t.Run("zero-configuration client falls back to empty (D-21)", func(t *testing.T) {
		c := New() // no name, discard logger, debug off -> injection gate closed
		rt, captured := ctxTestCaptureContexts()
		c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
		c.httpClient.Transport = rt

		_, err := c.R().Get(ctxTestProbeURL)
		require.NoError(t, err)

		ctx := <-captured
		assert.Equal(t, "", RequestIDFromContext(ctx),
			"D-21 observable equivalence: without injection the getter returns the documented fallback")
		assert.True(t, StartedAtFromContext(ctx).IsZero(),
			"D-21 observable equivalence: without injection the start-time getter returns the zero time (O4 merged-value fallback)")
	})
}

// TestContext_AttemptFromContext_UpdatesPerRound is T-162: the attempt value
// carried by the request context is 1-based (11-api §8.2, aligned with
// OnRetry). M1 executes exactly one attempt per request, so the observable
// value is 1; the per-round progression 1,2,3 is asserted in retry_test.go
// (see the file header scope note).
func TestContext_AttemptFromContext_UpdatesPerRound(t *testing.T) {
	c := New().SetDebug(true) // D-21 gate alternative to SetName
	rt, captured := ctxTestCaptureContexts()
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = rt

	_, err := c.R().Get(ctxTestProbeURL)
	require.NoError(t, err)

	ctx := <-captured
	assert.Equal(t, 1, AttemptFromContext(ctx),
		"the first (and in M1 only) attempt MUST be 1-based == 1 (11-api §8.2)")
}

// TestContext_StartedAtFromContext is T-163: StartedAtFromContext MUST
// return the logical request start time — non-zero and in UTC (11-api §8.2),
// stamped when the request begins.
func TestContext_StartedAtFromContext(t *testing.T) {
	c := New().SetName("ctx-probe") // D-21 gate: a named client enables injection
	rt, captured := ctxTestCaptureContexts()
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = rt

	testStart := time.Now()
	_, err := c.R().Get(ctxTestProbeURL)
	require.NoError(t, err)
	testEnd := time.Now()

	ctx := <-captured
	startedAt := StartedAtFromContext(ctx)
	assert.False(t, startedAt.IsZero(), "11-api §8.2: the start time MUST be non-zero")
	assert.Equal(t, time.UTC, startedAt.Location(), "11-api §8.2: the start time MUST be UTC")
	assert.False(t, startedAt.Before(testStart), "MUST be stamped when the request starts")
	assert.False(t, startedAt.After(testEnd), "MUST NOT postdate the completed request")
}

// TestContext_ClientNameFromContext is T-164: SetName("myclient") →
// ClientNameFromContext MUST return "myclient" inside the request context
// (11-api §8.2/§2.2).
func TestContext_ClientNameFromContext(t *testing.T) {
	c := New().SetName("myclient")
	rt, captured := ctxTestCaptureContexts()
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = rt

	_, err := c.R().Get(ctxTestProbeURL)
	require.NoError(t, err)

	ctx := <-captured
	assert.Equal(t, "myclient", ClientNameFromContext(ctx))
}
