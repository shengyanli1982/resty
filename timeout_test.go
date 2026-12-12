package resty

// Timeout unit tests (M1-14).
//
// Assertion SSOT: docs/design/14-testing-strategy.md §3.2.7 (T-157, T-160)
// and docs/design/11-api-design.md §8.3/§8.4 (cancellation behavior, timeout
// layering). Slow-response fault injection follows 14-testing §4.2
// (handler-side delay); TP4 keeps sleeps minimal with wide tolerance margins.
//
// Scope note: T-158 (SetTotalTimeout spanning retries) and T-159
// (SetRetryTimeout capping backoff) depend on the retry loop (retry.go
// executeWithRetry, wired into middleware.go in M2-08). Per the M1-14
// dispatch they are NOT written here; they landed with retry_test.go
// (M2-12, 14-testing §7).

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// timeoutTestReleaseIdleConns sweeps the GLOBAL http.DefaultTransport idle
// pool after tests that issue real requests through stdlib/fallback
// transports, keeping the package-wide goleak guard (leak_test.go) green.
// P2-11 note: New() clients pool on their own private clone, released via
// newTestClient's t.Cleanup(c.Close) or an explicit Close. Local to this file
// per the M1-14 dispatch (no cross-file references to other workers' helpers).
func timeoutTestReleaseIdleConns() {
	http.DefaultTransport.(*http.Transport).CloseIdleConnections()
}

// TestTimeout_RequestTimeout_PerAttempt is T-157: SetTimeout(50ms) against a
// handler delayed by 200ms MUST fail with an error satisfying
// errors.Is(err, context.DeadlineExceeded) (14-testing §3.2.7; 11-api §8.4:
// requestTimeout expiry fails the current attempt).
func TestTimeout_RequestTimeout_PerAttempt(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		// §4.2 slow-response fault: 200ms delay, 4x the client timeout. The
		// request-context branch lets the handler return as soon as the
		// client's deadline closes the connection.
		select {
		case <-time.After(200 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	})
	c := New().SetBaseURL(srv.URL).SetTimeout(50 * time.Millisecond)
	t.Cleanup(timeoutTestReleaseIdleConns)

	start := time.Now()
	_, err := c.R().Get("/slow")
	elapsed := time.Since(start)

	require.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded,
		"requestTimeout expiry MUST surface as context.DeadlineExceeded")
	assert.Less(t, elapsed, 200*time.Millisecond,
		"the deadline MUST fire before the delayed handler responds")
}

// TestTimeout_ContextCancellation_Immediate is T-160: cancelling the user
// context MUST make the in-flight RoundTrip return immediately instead of
// waiting out the (long) request timeout (14-testing §3.2.7; 11-api §8.3:
// user cancellation propagates through the transport, and errors.Is(err,
// context.Canceled) distinguishes it from a deadline expiry).
func TestTimeout_ContextCancellation_Immediate(t *testing.T) {
	var arrivedOnce sync.Once
	requestArrived := make(chan struct{})

	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		arrivedOnce.Do(func() { close(requestArrived) })
		// Hold the request open until the client-side cancellation closes
		// the connection, which cancels the server-side request context.
		<-r.Context().Done()
	})
	// A long request timeout: the cancellation MUST beat it, never wait it
	// out ("MUST NOT 等到超时", T-160).
	c := New().SetBaseURL(srv.URL).SetTimeout(10 * time.Second)
	t.Cleanup(timeoutTestReleaseIdleConns)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		_, err := c.R().SetContext(ctx).Get("/hang")
		errCh <- err
	}()

	<-requestArrived
	cancel()

	// "MUST 立即返回": a generous 2s bound (TP4 tolerance) still fails an
	// implementation that waits out the 10s request timeout.
	select {
	case err := <-errCh:
		require.Error(t, err)
		assert.ErrorIs(t, err, context.Canceled,
			"user cancellation MUST surface as context.Canceled (11-api §8.3)")
	case <-time.After(2 * time.Second):
		t.Fatal("RoundTrip did not return immediately after context cancellation")
	}
}
