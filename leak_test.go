package resty

// Resource-leak tests (M1-10 TestMain guard + M3-08 fine-grained cases).
//
// Assertion SSOT: hook spec §9.1.2 classification 6 (T-89~T-92 case table)
// and §9.1.1 (leak-detection infrastructure: goleak for goroutines, fd or
// net.Conn wrapper counting for descriptors, tracking ReadCloser for body
// closes), docs/design/14-testing-strategy.md §2.6 (goleak strategy; per
// hook spec appendix F Q9 CLOSED the platform fd count of T-90 degrades to
// net.Conn wrapper counting on Windows — leak2ConnTracker applies that
// cross-platform equivalent everywhere) and docs/design/12-performance-
// resource-safety.md §8 (goleak verification spec).
//
// Coverage map (this file): T-89, T-90, T-91, T-92. The Client.Close
// lifecycle cases (T-87, T-113~T-118) live in client_close_test.go.

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// TestMain installs the package-wide goroutine-leak guard (14-testing §2.6;
// roadmap §8 quality gate, effective from M1). goleak's default filters
// already skip the testing-framework goroutines and the running goroutine
// itself, so no options are required at this stage.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// TestLeakPlaceholder guarantees that `go test -run TestLeak` matches at
// least one test, so the TestMain guard is exercised by the leak gate even
// before the fine-grained cases land. New is a pure constructor and starts
// no goroutines, so this test cannot trip goleak itself.
func TestLeakPlaceholder(t *testing.T) {
	require.NotNil(t, New())
}

// ---------------------------------------------------------------------------
// Helpers (M3-08, leak2* prefix per the task card)
// ---------------------------------------------------------------------------

// leak2ConnTracker counts client-side TCP connections opened through a
// custom DialContext: dials is the total number of successful dials, active
// is the number of connections currently open. This is the cross-platform
// net.Conn wrapper counting that hook spec appendix F Q9 (CLOSED) mandates
// as the Windows degradation of platform fd counting (T-90).
type leak2ConnTracker struct {
	dials  atomic.Int32
	active atomic.Int32
}

// dialContext dials through the stdlib dialer and wraps the live connection
// so its Close decrements the active count exactly once.
func (ct *leak2ConnTracker) dialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	ct.dials.Add(1)
	ct.active.Add(1)
	return &leak2CountingConn{Conn: conn, ct: ct}, nil
}

// leak2CountingConn is a net.Conn wrapper whose Close decrements the
// tracker's active count exactly once (net.Conn Close must be idempotent-
// safe: the transport may close a connection from several paths).
type leak2CountingConn struct {
	net.Conn
	ct   *leak2ConnTracker
	once sync.Once
}

// Close closes the underlying connection and records the release once.
func (cn *leak2CountingConn) Close() error {
	err := cn.Conn.Close()
	cn.once.Do(func() { cn.ct.active.Add(-1) })
	return err
}

// leak2NewCountingTransport returns a DefaultTransport clone whose dials are
// tracked plus the tracker itself (T-90/T-92). The caller owns the transport
// and releases its idle pool via t.Cleanup(tr.CloseIdleConnections).
//
// MaxIdleConnsPerHost is raised from the stdlib default of 2 so the pool can
// park a whole in-flight batch: otherwise pool-eviction churn — not leaked
// bodies — would inflate the dial count that T-90 asserts on.
func leak2NewCountingTransport() (*http.Transport, *leak2ConnTracker) {
	ct := &leak2ConnTracker{}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 128
	tr.DialContext = ct.dialContext
	return tr, ct
}

// leak2WaitActive polls the tracker until the active connection count reaches
// want (connection teardown completes slightly asynchronously) and fails the
// test after 3s — the client-side twin of wrcWaitConnsOpen.
func leak2WaitActive(t *testing.T, ct *leak2ConnTracker, want int32) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if ct.active.Load() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("client-side open connection count did not reach %d within 3s (active=%d)",
		want, ct.active.Load())
}

// leak2BodyTracker wraps a real response body and counts Close calls while
// DELEGATING them, so engine-side close tracking (T-91) never suppresses the
// underlying connection release. testutil_test.go's trackingReadCloser
// deliberately does not delegate (it is built for stub transports); the
// real-network paths here require delegation to stay goleak-clean.
type leak2BodyTracker struct {
	inner      io.ReadCloser
	closeCount atomic.Int32
	closed     atomic.Bool
}

// Read delegates to the wrapped body.
func (b *leak2BodyTracker) Read(p []byte) (int, error) { return b.inner.Read(p) }

// Close records the call and delegates to the wrapped body.
func (b *leak2BodyTracker) Close() error {
	b.closeCount.Add(1)
	b.closed.Store(true)
	return b.inner.Close()
}

// leak2ClosedListenerAddr returns a 127.0.0.1 address whose listener has
// just been closed, so dialing it fails immediately with connection-refused
// — the zero-external-network error path (task card: 192.0.2.1 TEST-NET or a
// closed listener; a closed loopback listener avoids TEST-NET black-hole
// latency across hundreds of iterations).
func leak2ClosedListenerAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}

// ---------------------------------------------------------------------------
// T-89 ~ T-92 (hook spec §9.1.2 classification 6)
// ---------------------------------------------------------------------------

// TestLeak_NoGoroutineAfter1000_goleak is T-89 (hook spec §9.1.2; §5.4;
// §5.2; 14-testing §2.6: fine-grained goleak.VerifyNone): 1000 requests
// mixing the success / HTTP-error / network-error / panic-hook / retry /
// codec-fail paths under goleak.VerifyNone — after Client.Close() the
// goroutine count MUST regress to the baseline; the engine MUST NOT leave
// any goroutine behind.
func TestLeak_NoGoroutineAfter1000_goleak(t *testing.T) {
	const total = 1000
	var okHits, err500Hits, badJSONHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			okHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/500":
			err500Hits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"boom"}`))
		case "/badjson":
			badJSONHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`not valid json`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close() // idempotent safety net for early assertion failures
	deadAddr := leak2ClosedListenerAddr(t)

	tr := http.DefaultTransport.(*http.Transport).Clone()
	c := New().SetBaseURL(srv.URL)
	c.SetTransport(tr)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		AddRetryCondition(wrcRetryOn5xx) // the retry path is armed per request below

	type leak2Outcome struct {
		err    error
		status int
	}
	outcomes := make([]leak2Outcome, total)

	// Windows hardening (T-85 pattern): cap the concurrently in-flight
	// requests so the dial rate stays within the httptest listener backlog;
	// all 1000 mixed-path iterations still run through the one shared Client.
	const maxInFlight = 64
	sem := make(chan struct{}, maxInFlight)
	var wg sync.WaitGroup
	for i := range total {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			var o leak2Outcome
			switch i % 6 {
			case 0: // success path with JSON decode
				var v map[string]any
				resp, err := c.R().SetResult(&v).Get("/ok")
				o.err = err
				if resp != nil {
					o.status = resp.StatusCode()
				}
			case 1: // HTTP-error path: non-2xx without retry budget (T-99)
				resp, err := c.R().Get("/500")
				o.err = err
				if resp != nil {
					o.status = resp.StatusCode()
				}
			case 2: // network-error path: refused connect, zero external net
				_, o.err = c.R().Get("http://" + deadAddr + "/")
			case 3: // panic-hook path: request-level HK-001 panics
				_, o.err = c.R().
					OnBeforeRequest(func(context.Context, *Request) error { panic("t89-boom") }).
					Get("/ok")
			case 4: // retry path: one retry against the always-500 endpoint
				resp, err := c.R().SetRetryCount(1).Get("/500")
				o.err = err
				if resp != nil {
					o.status = resp.StatusCode()
				}
			case 5: // codec-fail path: invalid JSON body with SetResult
				var v map[string]any
				_, o.err = c.R().SetResult(&v).Get("/badjson")
			}
			outcomes[i] = o
		}()
	}
	wg.Wait()

	// Every path MUST have produced the definite outcome of its kind —
	// otherwise the "mixed paths" premise of the leak assertion is vacuous.
	// Index counts over i%6 for total=1000: cases 0~3 occur 167 times,
	// cases 4 and 5 occur 166 times each.
	for i, o := range outcomes {
		switch i % 6 {
		case 0:
			require.NoError(t, o.err, "i=%d: success path", i)
			require.Equal(t, http.StatusOK, o.status, "i=%d", i)
		case 1:
			require.NoError(t, o.err, "i=%d: non-2xx is not an engine error by default (T-99)", i)
			require.Equal(t, http.StatusInternalServerError, o.status, "i=%d", i)
		case 2:
			require.Error(t, o.err, "i=%d: network-error path MUST fail", i)
		case 3:
			var hookErr *HookError
			require.True(t, errors.As(o.err, &hookErr), "i=%d: panic path MUST surface *HookError", i)
			require.True(t, hookErr.Panicked, "i=%d: recovered panic flag set (§4.3.3)", i)
		case 4:
			require.NoError(t, o.err, "i=%d: an exhausted budget over a non-2xx response keeps err nil (T-156/C-01)", i)
			require.Equal(t, http.StatusInternalServerError, o.status, "i=%d", i)
		case 5:
			var codecErr *CodecError
			require.True(t, errors.As(o.err, &codecErr), "i=%d: codec-fail path MUST surface *CodecError", i)
		}
	}
	// The mix really happened: 167 success hits, 167 single-shot 500s plus
	// 166×2 retried 500s = 499 error hits, 166 codec-fail hits, and the
	// 167 panic-path requests never reached the server (§5.4.3 pre-send
	// short-circuit — otherwise okHits would be 334).
	assert.Equal(t, int32(167), okHits.Load(), "success-path hits (panic path MUST NOT reach the server)")
	assert.Equal(t, int32(499), err500Hits.Load(), "single-shot 500s (167) plus retried 500s (166×2)")
	assert.Equal(t, int32(166), badJSONHits.Load(), "codec-fail hits")

	// Full teardown BEFORE the leak verification (T-66 pattern): the Close
	// under test releases the client pool, then the server drains, so no
	// transport goroutine outlives the check.
	c.Close()
	srv.Close()

	goleak.VerifyNone(t)
}

// TestLeak_NoFDAfter1000 is T-90 (hook spec §9.1.2; §5.4.1; §5.4.2; §9.1.1
// "fd 泄漏检测"; appendix F Q9 CLOSED: the platform fd count degrades to
// net.Conn wrapper counting on Windows — applied cross-platform here):
// after 1000 requests the open descriptor (connection) count MUST regress to
// the baseline, every round's response body MUST have been closed, and the
// test MUST run under -race (verification command).
func TestLeak_NoFDAfter1000(t *testing.T) {
	const total = 1000
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	tr, ct := leak2NewCountingTransport()
	t.Cleanup(tr.CloseIdleConnections)
	c := New().SetBaseURL(srv.URL)
	c.SetTransport(tr)

	type leak2Outcome struct {
		err    error
		status int
	}
	outcomes := make([]leak2Outcome, total)

	// Windows hardening (T-85 pattern): semaphore-batched in-flight requests.
	const maxInFlight = 64
	sem := make(chan struct{}, maxInFlight)
	var wg sync.WaitGroup
	for i := range total {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			resp, err := c.R().Get("/fd")
			o := leak2Outcome{err: err}
			if resp != nil {
				o.status = resp.StatusCode()
			}
			outcomes[i] = o
		}()
	}
	wg.Wait()

	for i, o := range outcomes {
		require.NoError(t, o.err, "i=%d: every round MUST complete", i)
		require.Equal(t, http.StatusOK, o.status, "i=%d", i)
	}

	// Every round's body MUST have been closed: an unclosed/undrained body
	// pins its connection and forces the transport to dial a fresh one per
	// request (~1000 dials); with the bodies closed and pooled, the dial
	// count stays near the in-flight cap (§5.4.1/§5.4.2 single-point close).
	dials := ct.dials.Load()
	assert.LessOrEqual(t, int(dials), 4*maxInFlight,
		"connections MUST be reused across the 1000 rounds — bodies closed and drained (dials=%d)", dials)

	// fd (connection count) regression to baseline: Close releases the
	// pooled connections; the client-side open count MUST drop to the
	// pre-test baseline of zero (12-perf §6: CloseIdleConnections → every
	// idle connection's goroutines exit, the descriptors go with them).
	c.Close()
	leak2WaitActive(t, ct, 0)
}

// TestLeak_BodyClosedOnAllErrorPaths_TrackedReadCloser is T-91 (hook spec
// §9.1.2; §5.4.1; §5.4.2; §9.1.1 "Body Close 跟踪"): a tracking ReadCloser
// wrapping the real response body observes Close() on every failure path —
// error / panic / ctx-cancel / codec-fail / hook-shortcircuit. On each path
// Close MUST have been called at least once (no missed close) and repeated
// Close MUST be idempotent (panic-free).
func TestLeak_BodyClosedOnAllErrorPaths_TrackedReadCloser(t *testing.T) {
	// newTrackedClient builds a client whose response bodies are replaced by
	// a leak2BodyTracker through an HK-007 WrapTransport decorator. RoundTrip
	// runs on the caller's goroutine (hook spec §5.2 synchronous model), so
	// the atomic slot is a safe hand-off for the single-request subtests.
	newTrackedClient := func(t *testing.T, handler http.HandlerFunc) (*Client, *atomic.Pointer[leak2BodyTracker]) {
		t.Helper()
		srv := newTestServer(t, handler)
		tr := http.DefaultTransport.(*http.Transport).Clone()
		t.Cleanup(tr.CloseIdleConnections)
		c := New().SetBaseURL(srv.URL)
		c.SetTransport(tr)
		slot := &atomic.Pointer[leak2BodyTracker]{}
		c.WrapTransport(func(next http.RoundTripper) http.RoundTripper {
			return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				resp, err := next.RoundTrip(req)
				if err != nil || resp == nil {
					return resp, err
				}
				trk := &leak2BodyTracker{inner: resp.Body}
				slot.Store(trk)
				resp.Body = trk
				return resp, nil
			})
		})
		return c, slot
	}
	jsonOK := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}
	// assertClosed pins the T-91 invariant: closed at least once by the
	// engine's single cleanup point (§5.4.1), and a repeated Close is
	// idempotent (the tracker and the stdlib body both tolerate it).
	assertClosed := func(t *testing.T, slot *atomic.Pointer[leak2BodyTracker]) {
		t.Helper()
		trk := slot.Load()
		require.NotNil(t, trk, "the response body MUST have been wrapped by the tracker")
		assert.True(t, trk.closed.Load(), "the body MUST be closed on this path (§5.4.1)")
		assert.GreaterOrEqual(t, trk.closeCount.Load(), int32(1),
			"Close MUST be called at least once — no missed close (T-91)")
		require.NotPanics(t, func() { _ = trk.Close() },
			"repeated Close MUST be idempotent (T-91)")
	}

	t.Run("error path: non-2xx surfaced as error via SetErrorOnNon2xx", func(t *testing.T) {
		c, slot := newTrackedClient(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"boom"}`))
		})
		c.SetErrorOnNon2xx(true)

		_, err := c.R().Get("/fail")
		require.Error(t, err, "non-2xx MUST surface as an error when enabled (T-98)")
		assertClosed(t, slot)
	})

	t.Run("panic path: HK-002 panic unwinds through the cleanup frame", func(t *testing.T) {
		c, slot := newTrackedClient(t, jsonOK)
		c.OnAfterResponse(func(context.Context, *Request, *Response) error { panic("t91-boom") })

		_, err := c.R().Get("/panic")
		require.Error(t, err)
		var hookErr *HookError
		require.True(t, errors.As(err, &hookErr), "the panic surfaces as *HookError (§4.3.3)")
		require.True(t, hookErr.Panicked)
		assertClosed(t, slot)
	})

	t.Run("ctx-cancel path: cancellation mid-body closes the body", func(t *testing.T) {
		writing := make(chan struct{})
		var writeOnce sync.Once
		c, slot := newTrackedClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(1<<20))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(make([]byte, 4096)) // first chunk, then stall
			w.(http.Flusher).Flush()
			writeOnce.Do(func() { close(writing) })
			// Hold the body open until the client cancels (safety timeout so
			// a broken cancel can never wedge httptest Close during cleanup).
			select {
			case <-r.Context().Done():
			case <-time.After(10 * time.Second):
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			select {
			case <-writing: // server sent headers + first chunk
			case <-time.After(5 * time.Second):
			}
			// Let the client block inside the buffering read so the
			// cancellation definitely hits the mid-body window (T-52 pattern).
			time.Sleep(50 * time.Millisecond)
			cancel()
		}()

		_, err := c.R().SetContext(ctx).Get("/slow")
		require.Error(t, err, "§5.4.6: ctx cancellation aborts the request immediately")
		assert.ErrorIs(t, err, context.Canceled, "§4.3.3: the cancellation error reaches the caller")
		assertClosed(t, slot)
	})

	t.Run("codec-fail path: decode error keeps the single-point close", func(t *testing.T) {
		c, slot := newTrackedClient(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`not valid json`))
		})

		var v map[string]any
		_, err := c.R().SetResult(&v).Get("/badjson")
		require.Error(t, err, "a decode failure MUST surface as an error (C4)")
		var codecErr *CodecError
		require.True(t, errors.As(err, &codecErr), "the decode failure surfaces as *CodecError (§4.3.5)")
		assertClosed(t, slot)
	})

	t.Run("hook-shortcircuit path: HK-002 error short-circuits with the body closed", func(t *testing.T) {
		c, slot := newTrackedClient(t, jsonOK)
		c.OnAfterResponse(func(context.Context, *Request, *Response) error {
			return errors.New("t91-shortcircuit")
		})

		_, err := c.R().Get("/shortcircuit")
		require.Error(t, err, "the HK-002 short-circuit error reaches the caller (§4.3.3)")
		assertClosed(t, slot)
	})
}

// TestLeak_ConnReleasedToPoolOnCtxCancel is T-92 (hook spec §9.1.2; §5.4.6):
// after a ctx cancellation the connection MUST be released (returned to the
// pool or closed — a canceled connection is destroyed, not parked), the pool
// MUST keep serving subsequent requests, and the open/idle connection count
// MUST stay bounded across repeated cancel/reuse cycles instead of growing
// monotonically.
func TestLeak_ConnReleasedToPoolOnCtxCancel(t *testing.T) {
	const cycles = 5
	slowStarted := make(chan struct{}, cycles)
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			w.Header().Set("Content-Length", strconv.Itoa(1<<20))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(make([]byte, 4096)) // first chunk, then stall
			w.(http.Flusher).Flush()
			select {
			case slowStarted <- struct{}{}:
			default:
			}
			// Hold the body open until the client cancels (safety timeout so
			// a broken cancel can never wedge httptest Close during cleanup).
			select {
			case <-r.Context().Done():
			case <-time.After(10 * time.Second):
			}
			return
		}
		_, _ = w.Write([]byte("fast-ok"))
	})

	tr, ct := leak2NewCountingTransport()
	t.Cleanup(tr.CloseIdleConnections)
	c := New().SetBaseURL(srv.URL)
	c.SetTransport(tr)

	for cycle := range cycles {
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			select {
			case <-slowStarted: // server sent headers + first chunk
			case <-time.After(5 * time.Second):
			}
			// Land the cancellation inside the mid-body buffering read
			// (T-52 pattern); the goroutine exits right after.
			time.Sleep(50 * time.Millisecond)
			cancel()
		}()

		_, err := c.R().SetContext(ctx).Get("/slow")
		require.ErrorIs(t, err, context.Canceled,
			"cycle %d: the canceled request MUST surface context.Canceled (§4.3.3)", cycle)
		cancel() // release the ctx resources (idempotent with the goroutine's cancel)

		// The pool MUST stay usable after the cancellation (T-92: 后续请求
		// MUST 能复用连接池) — the canceled connection is destroyed, not
		// left dangling, and the next request is served normally.
		resp, ferr := c.R().Get("/fast")
		require.NoError(t, ferr, "cycle %d: the pool MUST serve subsequent requests", cycle)
		require.Equal(t, "fast-ok", resp.String(), "cycle %d", cycle)

		// Bounded, NOT monotonically growing: at this point only the fast
		// request's pooled connection may be open (plus, transiently, the
		// canceled one while its teardown completes). A leaked canceled
		// connection would push the count up on every cycle.
		require.LessOrEqual(t, ct.active.Load(), int32(2),
			"cycle %d: the open connection count MUST stay bounded (T-92)", cycle)
	}

	// Across all cycles the dial count MUST stay near the per-cycle need
	// (the canceled connection dies, its replacement is dialed): a
	// monotonically accumulating pool of never-released connections would
	// force many more dials and a growing active count.
	assert.LessOrEqual(t, int(ct.dials.Load()), 3*cycles,
		"dials MUST stay bounded across %d cancel/reuse cycles (dials=%d)", cycles, ct.dials.Load())

	// Full release: after Close no client-side connection remains — the
	// count is back at the pre-test baseline of zero.
	c.Close()
	leak2WaitActive(t, ct, 0)
}
