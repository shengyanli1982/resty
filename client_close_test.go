package resty

// Client.Close lifecycle tests (M3-08).
//
// Assertion SSOT: docs/design/14-testing-strategy.md §3.2.2 (T-113~T-118 case
// table) and hook spec §9.1.2 classification 5 (T-87), plus the normative
// clauses they cite: 11-api §2.5 (Close semantics: idempotent, requests after
// Close return ErrClientClosed, `func (c *Client) Close()` carries no error
// return — Orchestrator ruling per 11-api §2.5 / 15-eco §4.1 original text),
// 15-eco §4.1/§4.2/§4.3 (Close MUST NOT close other resources of an injected
// http.Client — only CloseIdleConnections; MUST NOT wait for in-flight
// requests; gs shutdown cascade) and 12-perf §8 (goleak verification).
//
// Coverage map (this file): T-87, T-113, T-114, T-115, T-116, T-117, T-118.
// The fine-grained resource-leak cases (T-89~T-92) live in leak_test.go.
//
// T-118 simulates the gs integration WITHOUT importing gs (task card: zero
// external dependencies): clsGSSim reproduces the 15-eco §4.3 contract
// surface — GetStopContext + RegisterCancelHandles(func()) + parallel handler
// invocation (the §4.2 sequence: cancel stopCtx first, then run handlers).

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// clsIdleCountingRT is a recording RoundTripper that also implements
// CloseIdleConnections, so the Close() delegation onto an injected
// *http.Client becomes observable without any real networking (T-116).
type clsIdleCountingRT struct {
	closeIdleCalls atomic.Int32
	roundTrips     atomic.Int32
}

// RoundTrip records the call and returns a stub 200 response.
func (rt *clsIdleCountingRT) RoundTrip(req *http.Request) (*http.Response, error) {
	rt.roundTrips.Add(1)
	body := "stub-ok"
	return &http.Response{
		StatusCode:    http.StatusOK,
		Header:        http.Header{"Content-Type": []string{"text/plain; charset=utf-8"}},
		Body:          io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}, nil
}

// CloseIdleConnections records the delegation from http.Client.
func (rt *clsIdleCountingRT) CloseIdleConnections() { rt.closeIdleCalls.Add(1) }

// clsGSSim is a zero-dependency stand-in for gs.TerminateSignal (15-eco
// §4.2/§4.3): it owns the stop context, accepts cancel handles with the
// gs-compatible `func()` signature and fires the shutdown cascade in the
// documented order — cancel the stop context first (in-flight requests
// sense it via Request.SetContext(stopCtx)), then run the registered
// handles in parallel and wait for all of them (WaitForSync semantics).
type clsGSSim struct {
	stopCtx context.Context
	stop    context.CancelFunc
	mu      sync.Mutex
	handles []func()
}

// clsNewGSSim creates a simulation with a live (not yet canceled) stop
// context, mirroring gs.NewTerminateSignal().
func clsNewGSSim() *clsGSSim {
	ctx, cancel := context.WithCancel(context.Background())
	return &clsGSSim{stopCtx: ctx, stop: cancel}
}

// GetStopContext returns the stop context (gs: sig.GetStopContext()).
func (g *clsGSSim) GetStopContext() context.Context { return g.stopCtx }

// RegisterCancelHandles appends shutdown callbacks (gs:
// sig.RegisterCancelHandles(func() { client.Close() })).
func (g *clsGSSim) RegisterCancelHandles(fns ...func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.handles = append(g.handles, fns...)
}

// TerminateSignal fires the shutdown cascade (§4.2): cancel the stop
// context, then invoke the registered handles in parallel and wait for all
// of them to complete.
func (g *clsGSSim) TerminateSignal() {
	g.stop()
	g.mu.Lock()
	handles := make([]func(), len(g.handles))
	copy(handles, g.handles)
	g.mu.Unlock()
	var wg sync.WaitGroup
	for _, fn := range handles {
		wg.Add(1)
		go func(f func()) {
			defer wg.Done()
			f()
		}(fn)
	}
	wg.Wait()
}

// TestClient_Close_Idempotent is T-113 (14-testing §3.2.2; 11-api §2.5
// "幂等：多次调用安全"; 15-eco §4.1: atomic CAS guarantees the release body
// runs at most once): three consecutive Close() calls MUST NOT panic — the
// first closes the pooled idle connection, the next two return early.
func TestClient_Close_Idempotent(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	c := newTestClient(t, srv)
	t.Cleanup(wrcReleaseIdleConns) // safety net: global fallback sweep (P2-11: the client's own pool is closed by newTestClient's cleanup)

	// A real pooled connection exists, so the idempotent Close actually
	// exercises CloseIdleConnections against a live pool before the repeats.
	resp, err := c.R().Get("/ping")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	require.NotPanics(t, func() {
		c.Close()
		c.Close()
		c.Close()
	}, "three consecutive Close() calls MUST NOT panic (T-113; 11-api §2.5)")
}

// TestClient_Close_SubsequentRequestFails is T-114 (14-testing §3.2.2;
// 11-api §2.5 "Close 后发起请求返回 ErrClientClosed"; 15-eco §4.1 semantics 1):
// after Close, R().Get(url) MUST return ErrClientClosed and the closed client
// MUST NOT dispatch anything to the server.
func TestClient_Close_SubsequentRequestFails(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte("ok"))
	})
	c := newTestClient(t, srv)
	t.Cleanup(wrcReleaseIdleConns)

	c.Close()

	resp, err := c.R().Get("/after-close")
	require.ErrorIs(t, err, ErrClientClosed,
		"requests issued after Close MUST return ErrClientClosed (T-114; 11-api §2.5)")
	require.NotNil(t, resp, "engine-level failures still return a Response (contract C-01)")
	assert.Equal(t, int32(0), hits.Load(),
		"a closed client MUST fail fast without reaching the server (15-eco §4.1 semantics 1)")
}

// TestClient_Close_ReleasesIdleConns is T-115 (14-testing §3.2.2; 10-arch
// §4.1; 12-perf §8.1/§8.2; 11-api §2.5 "每条持久连接派生 2 个常驻
// goroutine"): 10 requests over the pooled keep-alive connection, then
// Close() — goleak.VerifyNone asserts the goroutine count regressed to the
// baseline (zero leftovers).
func TestClient_Close_ReleasesIdleConns(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close() // idempotent safety net for early assertion failures

	c := New().SetBaseURL(srv.URL)
	defer c.Close() // idempotent safety net

	for i := range 10 {
		resp, err := c.R().Get("/ping")
		require.NoError(t, err, "request %d MUST succeed", i)
		require.Equal(t, http.StatusOK, resp.StatusCode(), "request %d", i)
	}

	// Full teardown BEFORE the leak verification (established T-66 pattern):
	// the client-side idle connections first — this is the action under test
	// — then the server (Close blocks until outstanding work completes), so
	// no transport goroutine outlives the check.
	c.Close()
	srv.Close()

	goleak.VerifyNone(t)
}

// TestClient_Close_DoesNotAffectInjectedHTTPClient is T-116 (14-testing
// §3.2.2; 11-api §2.5 "MUST NOT 关闭用户通过 SetHTTPClient 注入对象的其他
// 资源（仅 CloseIdleConnections）"; 15-eco §4.1): SetHTTPClient(custom) +
// Close() — custom's Transport MUST NOT be nil'ed or replaced, custom's
// other fields MUST stay untouched, and the ONLY operation performed on the
// injected client is CloseIdleConnections.
func TestClient_Close_DoesNotAffectInjectedHTTPClient(t *testing.T) {
	rt := &clsIdleCountingRT{}
	custom := &http.Client{Transport: rt, Timeout: 7 * time.Second}

	c := New().SetBaseURL("http://resty.invalid")
	c.SetHTTPClient(custom)

	// Precondition: the injected client is the one in service (T-166
	// semantics), so the Close delegation below is observably on custom.
	resp, err := c.R().Get("/probe")
	require.NoError(t, err)
	require.Equal(t, "stub-ok", resp.String())
	require.Equal(t, int32(1), rt.roundTrips.Load())

	c.Close()

	require.NotNil(t, custom.Transport,
		"custom's Transport MUST NOT be nil'ed by Close (T-116; 11-api §2.5)")
	assert.Same(t, rt, custom.Transport,
		"the injected Transport MUST NOT be replaced (11-api §2.5)")
	assert.Same(t, custom, c.httpClient,
		"the injected *http.Client itself MUST NOT be closed or swapped (15-eco §4.1)")
	assert.Equal(t, 7*time.Second, custom.Timeout,
		"other resources/fields of the injected client MUST NOT be touched (11-api §2.5)")
	assert.Equal(t, int32(1), rt.closeIdleCalls.Load(),
		"Close MUST perform exactly one CloseIdleConnections delegation and nothing else (T-116)")
	assert.Equal(t, int32(1), rt.roundTrips.Load(),
		"Close MUST NOT dispatch requests through the injected client")
}

// TestClient_Close_ConcurrentWithRequest is T-117 (14-testing §3.2.2; T-87
// extension; 15-eco §4.1: Close is non-blocking and in-flight requests are
// governed by ctx, not by Close): Close() racing with R().Get() MUST NOT
// panic or data race, and every request MUST either succeed or return
// ErrClientClosed — the transport replays the idempotent GET on a fresh
// connection when CloseIdleConnections races the dispatch, so no third
// outcome is permitted.
func TestClient_Close_ConcurrentWithRequest(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	tr := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(tr.CloseIdleConnections)
	c := New().SetBaseURL(srv.URL)
	c.SetTransport(tr)

	// Warm-up: freeze the chain and pool one connection so the Close below
	// races against a live pool (the interesting window).
	warm, err := c.R().Get("/warmup")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, warm.StatusCode())

	const workers = 32
	type clsOutcome struct {
		ok        bool
		closedErr bool
		other     error
		status    int
	}
	outcomes := make([]clsOutcome, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			resp, err := c.R().Get("/concurrent")
			switch {
			case err == nil:
				outcomes[i] = clsOutcome{ok: true, status: resp.StatusCode()}
			case errors.Is(err, ErrClientClosed):
				outcomes[i] = clsOutcome{closedErr: true}
			default:
				outcomes[i] = clsOutcome{other: err}
			}
		}()
	}
	close(start)
	c.Close() // races with the 32 in-flight requests (T-117)
	wg.Wait()

	for i, o := range outcomes {
		require.NoError(t, o.other,
			"worker %d: the request MUST succeed or return ErrClientClosed — nothing else (T-117)", i)
		require.True(t, o.ok || o.closedErr, "worker %d: a definite outcome is required (T-117)", i)
		if o.ok {
			assert.Equal(t, http.StatusOK, o.status, "worker %d", i)
		}
	}
}

// TestClient_Close_GracefulShutdownIntegration is T-118 (14-testing §3.2.2;
// 10-arch P5; 15-eco §4.2/§4.3): the gs shutdown cascade, simulated with
// clsGSSim (zero external dependencies) — stopCtx bound to an in-flight
// request via SetContext, client.Close registered through
// RegisterCancelHandles; after TerminateSignal the in-flight request MUST be
// canceled via the stop context (§4.2: Close does NOT interrupt it), ALL
// connections MUST be released, and the client MUST be closed.
func TestClient_Close_GracefulShutdownIntegration(t *testing.T) {
	longStarted := make(chan struct{}, 1)
	srv, ctr := wrcNewConnCountingServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/long" {
			w.Header().Set("Content-Length", strconv.Itoa(1<<20))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(make([]byte, 4096)) // first chunk, then stall
			w.(http.Flusher).Flush()
			select {
			case longStarted <- struct{}{}:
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
		_, _ = w.Write([]byte("pong"))
	})

	tr := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(tr.CloseIdleConnections)
	c := New().SetBaseURL(srv.URL)
	c.SetTransport(tr)

	// gs wiring per §4.3: stopCtx for requests, Close registered as a
	// cancel handle (the method value matches the gs `func()` signature —
	// a direct consequence of the ruled no-error Close signature).
	sim := clsNewGSSim()
	sim.RegisterCancelHandles(c.Close)

	// Establish pooled idle connections that shutdown must release.
	for i := range 2 {
		resp, err := c.R().Get("/ping")
		require.NoError(t, err, "warm-up request %d", i)
		require.Equal(t, "pong", resp.String())
	}

	// In-flight long request bound to the stop context (§4.3:
	// SetContext(stopCtx) is how gs cancellation propagates).
	inflightErr := make(chan error, 1)
	go func() {
		_, err := c.R().SetContext(sim.GetStopContext()).Get("/long")
		inflightErr <- err
	}()

	select {
	case <-longStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the long request never reached the server")
	}
	time.Sleep(50 * time.Millisecond) // land the shutdown mid-body (T-52 pattern)

	sim.TerminateSignal() // SIGTERM equivalent: cancel stopCtx, then run handles

	select {
	case err := <-inflightErr:
		require.Error(t, err,
			"the in-flight request MUST be canceled by the stop context (§4.2: ctx governs in-flight, not Close)")
		assert.ErrorIs(t, err, context.Canceled,
			"§4.2: the cancellation propagates through stopContext into the request")
	case <-time.After(10 * time.Second):
		t.Fatal("the in-flight request MUST NOT hang across shutdown (§4.1: Close never waits)")
	}

	// T-118 assertion: after shutdown ALL connections are released — the
	// idle pool via the registered Close handle, the in-flight connection
	// via the ctx cancellation.
	wrcWaitConnsOpen(t, ctr, 0)

	// The Close handle really ran: the client is closed.
	_, err := c.R().Get("/ping")
	require.ErrorIs(t, err, ErrClientClosed,
		"the registered cancel handle MUST have closed the client (§4.3)")
}

// TestConcurrency_ClientCloseVsInflight is T-87 (hook spec §9.1.2
// classification 5; §6.5.4; §5.4; 14-testing §2.5: ≥100-goroutine stress is
// mandatory): in-flight Do() calls concurrently with Client.Close() and
// repeated CloseIdleConnections() MUST NOT panic, MUST NOT data race and
// MUST NOT hang — every in-flight request MUST either clearly succeed or
// clearly return an error.
func TestConcurrency_ClientCloseVsInflight(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	tr := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(tr.CloseIdleConnections)
	c := New().SetBaseURL(srv.URL)
	c.SetTransport(tr)

	// Guaranteed-success warm-up: freezes the chain and proves the server
	// works before the race starts.
	warm, err := c.R().Get("/warmup")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, warm.StatusCode())

	const (
		workers     = 128 // ≥100 goroutines (14-testing §2.5)
		perWorker   = 4
		maxInFlight = 64 // Windows hardening: capped in-flight (T-85 pattern)
	)
	var (
		wg       sync.WaitGroup
		sem      = make(chan struct{}, maxInFlight)
		inflight atomic.Int64
		success  atomic.Int64
		closedN  atomic.Int64
		otherN   atomic.Int64
		otherMu  sync.Mutex
		otherErr error
	)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perWorker {
				sem <- struct{}{}
				inflight.Add(1)
				resp, err := c.R().Get("/stress")
				inflight.Add(-1)
				<-sem
				switch {
				case err == nil && resp != nil && resp.StatusCode() == http.StatusOK:
					success.Add(1)
				case errors.Is(err, ErrClientClosed):
					closedN.Add(1)
				default:
					otherN.Add(1)
					otherMu.Lock()
					if otherErr == nil {
						otherErr = err
					}
					otherMu.Unlock()
				}
			}
		}()
	}

	// Closer: wait until requests are demonstrably in flight so the Close
	// lands inside the Do() window, then Close() (T-87 race target #1).
	wg.Add(1)
	go func() {
		defer wg.Done()
		deadline := time.Now().Add(5 * time.Second)
		for inflight.Load() < 8 && time.Now().Before(deadline) {
			runtime.Gosched()
		}
		c.Close()
	}()
	// Spinner: hammer CloseIdleConnections concurrently with the in-flight
	// requests (T-87 race target #2), bounded and race-free.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for spin := 0; spin < 2000; spin++ {
			c.httpClient.CloseIdleConnections()
			if c.closed.Load() {
				break
			}
			runtime.Gosched()
		}
	}()

	// MUST NOT hang: a watchdog turns a wedged request pool into a clear
	// test failure instead of relying on the package timeout.
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("T-87: in-flight requests MUST NOT hang when racing with Close()/CloseIdleConnections()")
	}

	total := int64(workers * perWorker)
	require.Equal(t, total, success.Load()+closedN.Load()+otherN.Load(),
		"every request MUST return a definite outcome — success or error, never a hang (T-87)")
	if n := otherN.Load(); n > 0 {
		// hook spec T-87 permits any explicit error for an in-flight request
		// caught by the race; log the first for visibility without failing.
		otherMu.Lock()
		t.Logf("T-87: %d in-flight requests returned a transport-level error during the Close race (first: %v)", n, otherErr)
		otherMu.Unlock()
	}

	// Close took effect during the stress: later requests fail fast.
	_, err = c.R().Get("/after-stress")
	require.ErrorIs(t, err, ErrClientClosed,
		"after the race the client MUST be closed (11-api §2.5)")
}

// TestClient_Close_SweepsOwnedHiddenBase is the P2-11 Close pin: when an
// HK-007 wrapper hides the resty-owned base clone (the outermost chain link
// is a plain RoundTripper WITHOUT CloseIdleConnections, so the stdlib
// delegation inside Close cannot reach the pool), Close MUST still release
// the owned pool's idle connections via the direct owned-base sweep —
// otherwise every default client with a wrapper would leak its keep-alive
// goroutines past Close (goleak).
func TestClient_Close_SweepsOwnedHiddenBase(t *testing.T) {
	srv, ctr := wrcNewConnCountingServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})

	c := New().SetBaseURL(srv.URL)
	require.True(t, c.ownsBaseTransport, "New() owns its private base clone (P2-11)")
	c.WrapTransport(func(next http.RoundTripper) http.RoundTripper {
		// roundTripperFunc implements ONLY RoundTrip: the frozen chain hides
		// the base from http.Client.CloseIdleConnections' interface check.
		return roundTripperFunc(next.RoundTrip)
	})

	resp, err := c.R().Get("/owned-sweep")
	require.NoError(t, err)
	require.Equal(t, "ok", resp.String())

	c.Close()
	// The idle connection MUST be gone even though the delegation path was
	// blocked by the wrapper (P2-11 owned-base sweep).
	wrcWaitConnsOpen(t, ctr, 0)

	// Idempotent second Close stays a no-op (T-113 semantics preserved).
	require.NotPanics(t, func() { c.Close() })
	wrcWaitConnsOpen(t, ctr, 0)
}

// TestClient_Close_InjectedTransportSingleSweep pins the P2-11 ownership
// boundary on the injection side: after SetTransport the base belongs to the
// caller — ownsBaseTransport is cleared, so Close performs exactly the one
// stdlib CloseIdleConnections delegation and MUST NOT sweep the injected
// transport a second time (T-116 counting semantics, extended to SetTransport).
func TestClient_Close_InjectedTransportSingleSweep(t *testing.T) {
	rt := &clsIdleCountingRT{}
	c := New().SetBaseURL("http://resty.invalid")
	c.SetTransport(rt)
	require.False(t, c.ownsBaseTransport,
		"a user-injected transport is NOT resty-owned (P2-11)")

	resp, err := c.R().Get("/probe")
	require.NoError(t, err)
	require.Equal(t, "stub-ok", resp.String())

	c.Close()
	assert.Equal(t, int32(1), rt.closeIdleCalls.Load(),
		"exactly one CloseIdleConnections delegation reaches the injected transport (T-116/P2-11)")
}

// TestClient_Close_UnbuiltNeverSweepsGlobalPool is the F-B2 pin (V5 probe
// shape): an UNBUILT resty.New() client — zero requests issued, so its
// httpClient.Transport is still nil and its private pool holds zero
// connections — MUST NOT sweep the GLOBAL http.DefaultTransport idle pool on
// Close, upholding New()'s GoDoc invariant "Close can never touch the global
// transport" (P2-11). Before the fix Close delegated to stdlib
// httpClient.CloseIdleConnections, whose nil-Transport fallback swept the
// global pool and killed unrelated raw-http keep-alive connections. The
// probe observes pool state through httptrace GotConn.Reused on bare
// http.DefaultClient GETs; the closing control group proves the probe can
// actually observe a sweep.
func TestClient_Close_UnbuiltNeverSweepsGlobalPool(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	// Global-pool hygiene for the package goleak guard: the bare GETs below
	// pool their connections on http.DefaultTransport.
	t.Cleanup(wrcReleaseIdleConns)

	// rawGet issues a bare GET through the GLOBAL DefaultTransport and
	// reports whether the connection was served from the global idle pool
	// (httptrace GotConn.Reused).
	rawGet := func() bool {
		var reused bool
		trace := &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused },
		}
		req, err := http.NewRequestWithContext(
			httptrace.WithClientTrace(context.Background(), trace),
			http.MethodGet, srv.URL, nil)
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, resp.Body)
		require.NoError(t, resp.Body.Close())
		return reused
	}

	// Establish one idle connection in the GLOBAL pool: the first GET dials,
	// the second proves the pool reuses it absent any interference.
	require.False(t, rawGet(), "baseline: the first bare GET MUST dial a fresh connection")
	require.True(t, rawGet(), "baseline: the pooled global connection MUST be reused")

	// Action under test: an unbuilt resty client is closed — zero requests
	// were ever issued, so httpClient.Transport is nil.
	unbuilt := New()
	require.Nil(t, unbuilt.httpClient.Transport, "precondition: the client was never built")
	require.True(t, unbuilt.ownsBaseTransport, "precondition: New() owns its private base clone (P2-11)")
	unbuilt.Close()

	assert.True(t, rawGet(),
		"F-B2: an unbuilt client's Close MUST NOT sweep the GLOBAL DefaultTransport idle pool (P2-11)")

	// Control group: a REAL global sweep is observable through the same
	// probe — proving the assertion above can detect the pollution.
	dt, ok := http.DefaultTransport.(*http.Transport)
	require.True(t, ok, "the control group requires the stock *http.Transport global")
	dt.CloseIdleConnections()
	assert.False(t, rawGet(),
		"control: after a real global sweep the next bare GET MUST dial again")
}

// TestConcurrency_CloseRacesFirstRequestBuild is the F-B1 pin (V8 probe
// shape): Close() on a COLD client concurrent with its FIRST request — the
// one that triggers the implicit Build — MUST stay free of data races under
// -race. Before the fix Build's frozen-chain installation (the only runtime
// write of httpClient.Transport, client_transport.go) raced the stdlib's
// lock-free read of the same field inside Close's
// httpClient.CloseIdleConnections delegation. The transportMu pair (Build
// write / Close read) serializes the two; 200 cold-start iterations make the
// window reliably observable for the race detector.
func TestConcurrency_CloseRacesFirstRequestBuild(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})

	const iterations = 200 // V8 probe shape: ≥200 cold Close ∥ first-Get races
	for range iterations {
		c := New().SetBaseURL(srv.URL)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); c.Close() }()
		// The request outcome is deliberately unconstrained: Close's CAS may
		// land first (ErrClientClosed) or the request may complete — the pin
		// is the ABSENCE of a race report, not the winner (T-117 semantics).
		go func() { defer wg.Done(); _, _ = c.R().Get("/race") }()
		wg.Wait()
		// Deterministic sweep for the package goleak guard: a Get that beat
		// Close's CAS may pool an idle connection on the private base AFTER
		// Close's sweep already ran (Close never interrupts in-flight
		// requests, 15-eco §4.1), so release the iteration pool here.
		if tr, ok := c.baseTransport.(*http.Transport); ok {
			tr.CloseIdleConnections()
		}
	}
}

// TestBuild_AfterClose_RefusesInstall is the deterministic F-B pin: Build()
// on a closed, never-built client MUST refuse to install the transport
// chain and report ErrClientClosed. Without the fix (the closed re-check
// inside Build's transportMu section) the install proceeded silently, the
// chain's idle pool escaped Close's sweep forever — the Close∥Build leak
// window — and Build returned nil, misreporting a usable client. The
// refusal keeps one error identity with the execute entry check
// (ErrClientClosed, 11-api §2.5) and is sticky on the deferred error
// channel like every recorded rejection.
func TestBuild_AfterClose_RefusesInstall(t *testing.T) {
	c := New()
	require.Nil(t, c.httpClient.Transport, "precondition: cold client, no chain installed yet")
	c.Close()

	err := c.Build()
	require.ErrorIs(t, err, ErrClientClosed,
		"F-B: Build on a closed client MUST refuse the installation and report the entry-check sentinel")
	require.Nil(t, c.httpClient.Transport,
		"F-B: a refused install MUST leave the chain un-installed — an installed chain escapes the Close sweep (the leak)")
	// Sticky on the deferred error channel: every later Build() reports the
	// same refusal (the recordDeferredError first-error-wins discipline).
	require.ErrorIs(t, c.Build(), ErrClientClosed,
		"F-B: the refusal is sticky — the second Build returns it as well")
	// Execute stays on the entry-check fast path (one error identity).
	_, err = c.R().Get("http://resty.invalid/x")
	require.ErrorIs(t, err, ErrClientClosed,
		"requests after Close keep failing fast (T-114; 11-api §2.5)")
}

// TestConcurrency_CloseRacesFirstRequest_NoEscapedChain is the F-B race
// pin: Close() ∥ the FIRST request (the implicit Build), N cold rounds —
// every request MUST either succeed or return ErrClientClosed (T-117
// semantics), and whenever the outcome IS ErrClientClosed the transport
// chain MUST NOT have been installed: that outcome can now also arise from
// Build's under-lock refusal (Close's CAS won the window), and a refused
// install is exactly what keeps the connection pool from escaping the
// Close sweep. goleak note: the package-wide TestMain guard covers
// goroutine-level leaks, but an escaped idle pool only self-heals at
// IdleConnTimeout — far beyond goleak's retry window — so the direct
// Transport probe is the precise per-round pin; the deterministic
// baseTransport sweep of the success rounds (the established
// TestConcurrency_CloseRacesFirstRequestBuild pattern) keeps the package
// guard clean.
func TestConcurrency_CloseRacesFirstRequest_NoEscapedChain(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})

	const iterations = 200
	for range iterations {
		c := New().SetBaseURL(srv.URL)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); c.Close() }()
		var getErr error
		go func() {
			defer wg.Done()
			_, getErr = c.R().Get("/race")
		}()
		wg.Wait()

		switch {
		case getErr == nil:
			// The request beat the CAS: the chain was installed and Close's
			// locked read swept it (scenario ② of the Build timing closure).
		case errors.Is(getErr, ErrClientClosed):
			// Either the execute entry check or Build's under-lock refusal —
			// both MUST leave the chain un-installed (F-B core invariant).
			require.Nil(t, c.httpClient.Transport,
				"F-B: an ErrClientClosed outcome MUST NOT carry an installed chain — an installed chain escapes the Close sweep")
		default:
			require.NoError(t, getErr,
				"the outcome MUST be success or ErrClientClosed — nothing else (T-117 semantics)")
		}

		// Deterministic sweep for the package goleak guard (see the test
		// comment): a Get that beat Close's CAS may pool an idle connection
		// AFTER Close's sweep ran.
		if tr, ok := c.baseTransport.(*http.Transport); ok {
			tr.CloseIdleConnections()
		}
	}
}
