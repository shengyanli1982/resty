package resty

// Client-level transport configuration tests (M2-11).
//
// Assertion SSOT: docs/design/14-testing-strategy.md §3.2.8 T-165~T-170 and
// §3.2.1 T-102, hook spec §9.1.1 T-15~T-17 (HK-007 contract) and §9.1.2
// T-85/T-86/T-88 (concurrency safety class), docs/design/11-api-design.md
// §2.1/§2.2 (pass-through setters, Build), hook spec §6.5 (CFG-002) and
// docs/design/10-architecture.md §4.6 (decoration chain). Assertions are
// derived from the spec documents, never reverse-engineered from the
// implementation.
//
// Helpers live in transport_test.go under the shared m211 prefix (C-12:
// wave-local helpers, unique prefix, no collision with parallel workers).

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/cookiejar"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTransport_WrapTransport_ThreeLayers is T-165 (14-testing §3.2.8;
// T-15 extension; 10-arch §4.6): with W1,W2,W3 registered on a real client,
// an end-to-end request MUST pass W1→W2→W3→base and the response MUST
// travel back base→W3→W2→W1 — wrapper[0] is the outermost layer.
func TestTransport_WrapTransport_ThreeLayers(t *testing.T) {
	m211ReleaseDefaultIdleConns(t)
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("three-layers"))
	})

	rec := &m211OrderRecorder{}
	c := newTestClient(t, srv)
	// Observable base: records "base" then performs the real dispatch.
	c.SetTransport(&m211MarkerRT{rec: rec, next: http.DefaultTransport})
	c.WrapTransport(m211MarkingWrapper(rec, "W1"))
	c.WrapTransport(m211MarkingWrapper(rec, "W2"))
	c.WrapTransport(m211MarkingWrapper(rec, "W3"))

	resp, err := c.R().Get("/three-layers")
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, "three-layers", resp.String())
	assert.Equal(t,
		[]string{"W1:req", "W2:req", "W3:req", "base", "W3:resp", "W2:resp", "W1:resp"},
		rec.sequence(),
		"request order MUST be W1→W2→W3→base with the response in reverse order (T-165)")
}

// TestTransport_SetHTTPClient_Preserved is T-166 (14-testing §3.2.8; 11-api
// §2.2 F20 pass-through; hook spec §6.5.1): SetHTTPClient(custom) MUST make
// custom the client's internal *http.Client, and subsequent requests MUST be
// dispatched through custom.
func TestTransport_SetHTTPClient_Preserved(t *testing.T) {
	marker := &m211MarkerRT{body: "via-custom-client"}
	custom := &http.Client{Transport: marker}

	c := New().SetBaseURL("http://resty.invalid")
	c.SetHTTPClient(custom)

	assert.Same(t, custom, c.httpClient,
		"the internal httpClient MUST be the injected custom client (T-166)")

	resp, err := c.R().Get("/anything")
	require.NoError(t, err)
	assert.Equal(t, "via-custom-client", resp.String())
	assert.Equal(t, 1, marker.callCount(),
		"subsequent requests MUST be dispatched through the injected client (T-166)")
	last := marker.lastRequest()
	require.NotNil(t, last)
	assert.Equal(t, "http://resty.invalid/anything", last.URL.String(),
		"the injected client MUST receive the fully resolved request")
}

// TestTransport_SetTransport_Direct is T-167 (14-testing §3.2.8; 11-api §2.2
// F20; hook spec §6.5.1): SetTransport(rt) MUST replace the underlying
// Transport the requests are dispatched through.
func TestTransport_SetTransport_Direct(t *testing.T) {
	marker := &m211MarkerRT{body: "direct-transport"}

	c := New().SetBaseURL("http://resty.invalid")
	c.SetTransport(marker)

	rt, ok := c.httpClient.Transport.(*m211MarkerRT)
	require.True(t, ok, "SetTransport MUST install rt as the underlying Transport (T-167)")
	assert.Same(t, marker, rt)

	resp, err := c.R().Get("/direct")
	require.NoError(t, err)
	assert.Equal(t, "direct-transport", resp.String())
	assert.Equal(t, 1, marker.callCount(),
		"the request MUST be dispatched through the replaced transport (T-167)")
}

// TestTransport_SetTLSClientConfig is T-168 (14-testing §3.2.8; 11-api §2.2
// F20 "透传，不改注入对象其他字段"; hook spec §6.5.1): SetTLSClientConfig(cfg)
// MUST place cfg on the underlying *http.Transport, and HTTPS requests MUST
// use it — the handshake below only succeeds when cfg (trusting the test
// server's certificate) is actually applied.
func TestTransport_SetTLSClientConfig(t *testing.T) {
	srv := newTestTLSServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("tls-ok"))
	})

	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	cfg := &tls.Config{RootCAs: pool} //nolint:gosec // test-only trust anchor for the local httptest TLS server

	c := New().SetBaseURL(srv.URL)
	c.SetTLSClientConfig(cfg)
	t.Cleanup(func() {
		// Release the private connection pool created for cfg (goleak).
		if tr, ok := c.httpClient.Transport.(*http.Transport); ok {
			tr.CloseIdleConnections()
		}
	})

	tr, ok := c.httpClient.Transport.(*http.Transport)
	require.True(t, ok, "the TLS config MUST land on an *http.Transport (T-168)")
	assert.Same(t, cfg, tr.TLSClientConfig,
		"cfg MUST be passed through to the transport's TLSClientConfig (11-api §2.2)")

	resp, err := c.R().Get("/secure")
	require.NoError(t, err,
		"the HTTPS request MUST succeed because cfg trusts the server certificate (T-168)")
	assert.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, "tls-ok", resp.String())
}

// TestTransport_SetCheckRedirect is T-169 (14-testing §3.2.8; 11-api §2.2
// F20; hook spec §6.5.1): SetCheckRedirect(fn) MUST install fn as the
// redirect policy, and a 302 redirect MUST invoke fn.
func TestTransport_SetCheckRedirect(t *testing.T) {
	m211ReleaseDefaultIdleConns(t)
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/target", http.StatusFound)
			return
		}
		_, _ = w.Write([]byte("landed"))
	})

	var redirects atomic.Int32
	c := newTestClient(t, srv)
	c.SetCheckRedirect(func(_ *http.Request, via []*http.Request) error {
		redirects.Add(1)
		assert.LessOrEqual(t, len(via), 1, "single 302 hop: the via chain stays short")
		return nil // default follow behavior
	})
	require.NotNil(t, c.httpClient.CheckRedirect,
		"SetCheckRedirect MUST install the policy on the underlying http.Client (11-api §2.2)")

	resp, err := c.R().Get("/redirect")
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode(), "the 302 MUST be followed to /target")
	assert.Equal(t, "landed", resp.String())
	assert.Equal(t, int32(1), redirects.Load(),
		"fn MUST be called for the 302 redirect (T-169)")
}

// TestTransport_SetCookieJar is T-170 (14-testing §3.2.8; 11-api §2.2 F20;
// hook spec §6.5.1): SetCookieJar(jar) MUST install jar on the underlying
// http.Client, and requests MUST use the jar to manage cookies across calls.
func TestTransport_SetCookieJar(t *testing.T) {
	m211ReleaseDefaultIdleConns(t)
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/set-cookie":
			http.SetCookie(w, &http.Cookie{Name: "sid", Value: "abc123", Path: "/"})
			_, _ = w.Write([]byte("set"))
		case "/read-cookie":
			ck, err := r.Cookie("sid")
			if err != nil {
				_, _ = w.Write([]byte("missing"))
				return
			}
			_, _ = w.Write([]byte(ck.Value))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	jar, err := cookiejar.New(nil)
	require.NoError(t, err)

	c := newTestClient(t, srv)
	c.SetCookieJar(jar)
	assert.Same(t, jar, c.httpClient.Jar,
		"SetCookieJar MUST install jar on the underlying http.Client (11-api §2.2)")

	respSet, err := c.R().Get("/set-cookie")
	require.NoError(t, err)
	assert.Equal(t, "set", respSet.String())

	respRead, err := c.R().Get("/read-cookie")
	require.NoError(t, err)
	assert.Equal(t, "abc123", respRead.String(),
		"the jar MUST manage cookies across requests (T-170)")
}

// TestClient_Build_Idempotent is T-102 (14-testing §3.2.1; 11-api §2.1):
// calling Build() twice in a row MUST NOT panic and the second call MUST be
// a no-op — the decoration chain is computed and installed exactly once.
// (client_test.go deliberately left this slot open for the M2 Build API.)
func TestClient_Build_Idempotent(t *testing.T) {
	var chainBuilds atomic.Int32
	c := New()
	c.WrapTransport(func(rt http.RoundTripper) http.RoundTripper {
		// Counts how many times the chain is actually constructed: a no-op
		// Build MUST NOT re-run the wrapper composition (sync.Once).
		chainBuilds.Add(1)
		return rt
	})

	require.NoError(t, c.Build())
	assert.Equal(t, int32(1), chainBuilds.Load(), "the first Build MUST construct the chain once")
	first := c.httpClient.Transport

	require.NotPanics(t, func() {
		require.NoError(t, c.Build(), "the second Build MUST be a no-op returning nil (T-102)")
	})
	assert.Equal(t, int32(1), chainBuilds.Load(),
		"the second Build MUST NOT rebuild the chain (no-op, T-102)")
	assert.Same(t, first, c.httpClient.Transport,
		"the installed transport MUST NOT be replaced by a later Build")

	require.NoError(t, c.Build()) // third call for good measure
	assert.Equal(t, int32(1), chainBuilds.Load())
}

// TestConcurrency_SharedClientManyGoroutines is T-85 (hook spec §9.1.2
// classification 5; 14-testing §2.5: ≥100-goroutine stress is mandatory):
// 500 goroutines share one Client whose Client-level HK-001 hook reads and
// writes per-request state on every request → go test -race MUST stay clean
// and each request's result MUST be isolated with no cross-talk.
//
// This exercises the implicit-Build path required by the M2-11 task card:
// the client is never Build()'d explicitly, so the 500 concurrent first
// requests race on the buildOnce freeze (11-api §2.1: "或由引擎在首次请求时
// 隐式调用"; sync.Once MUST install the chain exactly once).
//
// Note: the hook spec scenario mentions per-request UserData (§4.2.4); the
// M2 tree has no UserData field (10-arch §4.2 / 11-api §3.1 do not define
// one), so per-request headers serve as the state carrier read/written by
// the Client-level HK-001 and HK-010 hooks — the isolation property under
// test is identical.
func TestConcurrency_SharedClientManyGoroutines(t *testing.T) {
	const goroutines = 500

	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		// Echo both the hook-written stamp and the raw per-request header so
		// any cross-talk between the 500 in-flight requests becomes visible.
		_, _ = w.Write([]byte(r.Header.Get("X-M211-Stamp") + "|" + r.Header.Get("X-M211-Worker")))
	})

	// Own transport clone: the 500-connection pool belongs to this test and
	// is released deterministically for the goleak guard (task card: 自建
	// Transport + CloseIdleConnections).
	tr := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(tr.CloseIdleConnections)

	c := New().SetBaseURL(srv.URL)
	c.SetTransport(tr)
	c.OnBeforeRequest(func(_ context.Context, req *Request) error {
		// Client-level HK-001 reading and writing per-request state: the
		// value MUST belong to this request only (hook spec §5.2: hooks run
		// on the calling goroutine; different *Request instances MUST be
		// safe concurrently).
		id := req.header.Get("X-M211-Worker")
		req.SetHeader("X-M211-Stamp", "worker-"+id)
		return nil
	})
	c.OnRequestBuilt(func(_ context.Context, httpReq *http.Request) error {
		// Client-level HK-010 performing the same per-request read/write on
		// the wire form (hook spec §5.1.2 step 9), which makes the isolation
		// observable server-side. The engine runs HK-001 before the build
		// header merge (roadmap §9.13 invariant: encode → HK-001 → build →
		// HK-010), so the HK-001 header above is already present here.
		id := httpReq.Header.Get("X-M211-Worker")
		httpReq.Header.Set("X-M211-Stamp", "worker-"+id)
		return nil
	})

	type m211Outcome struct {
		body   string
		status int
		err    error
	}
	outcomes := make([]m211Outcome, goroutines)

	// No explicit Build(): the concurrent first requests trigger the
	// implicit freeze (T-85 "未显式 Build 直接并发请求" path).
	//
	// In-flight semaphore (Windows environment hardening): releasing all
	// 500 requests at once opens ~500 simultaneous dials, which overflows
	// the httptest listener backlog on Windows ("connectex: No connection
	// could be made because the target machine actively refused it") — an
	// environment flake, not a library defect. Capping the concurrently
	// in-flight requests keeps all 500 goroutines alive and sharing the one
	// Client — the implicit-Build race, the HK-001/HK-010 per-request state
	// isolation and the pooled-connection concurrency are all still
	// exercised — while the dial rate stays within the listener backlog.
	// Every assertion below is unchanged.
	const maxInFlight = 64
	sem := make(chan struct{}, maxInFlight)
	var wg sync.WaitGroup
	for i := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			id := strconv.Itoa(i)
			resp, err := c.R().SetHeader("X-M211-Worker", id).Get("/concurrent")
			if err != nil {
				outcomes[i] = m211Outcome{err: err}
				return
			}
			outcomes[i] = m211Outcome{body: resp.String(), status: resp.StatusCode()}
		}()
	}
	wg.Wait()

	for i, o := range outcomes {
		require.NoError(t, o.err, "goroutine %d: shared-client request MUST succeed", i)
		assert.Equal(t, http.StatusOK, o.status, "goroutine %d", i)
		assert.Equal(t, "worker-"+strconv.Itoa(i)+"|"+strconv.Itoa(i), o.body,
			"goroutine %d: result MUST be isolated, MUST NOT cross-talk (T-85)", i)
	}
	assert.True(t, c.built,
		"the concurrent first requests MUST have frozen the chain via the implicit Build")
}

// TestConcurrency_DynamicHookRegistrationWhileInflight is the T-86 negative
// assertion required by 00-dev-plan M2-06/M2-11 (hook spec §6.1.3 HK-007
// post-freeze exception; §6.5.2 "Transport 固化" row): once the chain is
// frozen — here implicitly by a real first request — a WrapTransport
// registration MUST NOT take effect; it MUST be recorded on the deferred
// error channel (c.err) plus a logr.Error line, and every later execution
// MUST return that sticky recorded error until a new Client is derived via
// Clone (§6.4.4: the freeze cannot be rolled back).
//
// Scope notes (escalated, not asserted here):
//   - The hook spec's original T-86 scenario (Layer-1 registration racing
//     in-flight requests via copy-on-write) is not exercisable in v1:
//     appendix F Q4 (CLOSED) defers COW — v1 is construction-phase
//     registration only (A5), and concurrent registration with in-flight
//     requests is a documented user-contract data race. Running it under
//     -race would flag the test itself, not the library.
//   - Whether Layer-1 hooks (e.g. OnBeforeRequest) registered after Build
//     are "无效 + c.err" (roadmap §9 #19, task card) or take effect on new
//     requests (hook spec §6.1.3 COW row) is an unresolved spec conflict
//     (vs appendix F Q4's no-runtime-guard convention); it is reported to
//     the Orchestrator and deliberately not asserted in either direction.
func TestConcurrency_DynamicHookRegistrationWhileInflight(t *testing.T) {
	m211ReleaseDefaultIdleConns(t)
	var hits atomic.Int64
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte("ok"))
	})

	sink := &m211LogSink{}
	c := newTestClient(t, srv)
	c.logger = logr.New(sink)

	// A successful first request freezes the chain implicitly.
	resp, err := c.R().Get("/inflight")
	require.NoError(t, err)
	require.Equal(t, "ok", resp.String())
	require.Equal(t, int64(1), hits.Load())

	var lateWraps atomic.Int32
	c.WrapTransport(func(rt http.RoundTripper) http.RoundTripper {
		lateWraps.Add(1)
		return rt
	})

	recorded := c.err
	require.Error(t, recorded,
		"the post-freeze registration MUST be recorded on c.err (T-86 negative)")
	assert.GreaterOrEqual(t, sink.countErrors(), 1,
		"the rejection MUST be logged via logr.Error (hook spec §6.1.3)")

	// Every later execution returns the recorded sticky error; the server is
	// never reached again and the rejected wrapper never joins the chain.
	_, err2 := c.R().Get("/after-freeze")
	assert.ErrorIs(t, err2, recorded, "the next Do MUST return the recorded error (T-17/T-86)")
	_, err3 := c.R().Get("/sticky")
	assert.ErrorIs(t, err3, recorded, "the deferred error MUST be sticky (§6.4.4)")
	assert.ErrorIs(t, c.Build(), recorded, "Build MUST keep reporting the sticky error")
	assert.Equal(t, int64(1), hits.Load(),
		"no request MUST reach the server after the rejection was recorded")
	assert.Equal(t, int32(0), lateWraps.Load(),
		"the rejected wrapper MUST NOT take effect (T-86 negative)")
}

// TestConcurrency_SharedRequestBuilder_DocumentedProhibition is T-88 (hook
// spec §9.1.2 classification 5; §4.2.4; §5.2 table row "同一 *Request 并发 |
// MUST NOT"): sharing one *Request builder across goroutines is prohibited.
// The spec accepts either engine detection (Send returns an error) or a
// documented prohibition ("在文档标注为未定义行为"). v1 ships the documented
// branch — the engine performs no detection and no synchronization for a
// shared *Request (appendix F Q4 construction-phase contract; client.go R()
// GoDoc) — so this test verifies the GoDoc prohibition is actually in place.
//
// Concurrent Send() on one shared *Request is deliberately NOT executed:
// the builder mutates its own state per execution by design, so that
// scenario is a user-contract data race in documented undefined-behavior
// territory; triggering it would fail the mandatory -race run (14-testing
// §2.5) without asserting any library guarantee. The race-safe combination
// of the §5.2 table — many goroutines, distinct *Request instances on a
// shared Client — is stressed by TestConcurrency_SharedClientManyGoroutines
// (T-85). This records the v1 actual-behavior baseline required by T-88.
func TestConcurrency_SharedRequestBuilder_DocumentedProhibition(t *testing.T) {
	// go test runs with the working directory set to the package directory,
	// so the GoDoc sources are read where the package ships them.
	clientSrc, err := os.ReadFile("client.go")
	require.NoError(t, err)
	assert.Contains(t, string(clientSrc), "MUST NOT be used concurrently",
		"the R() GoDoc MUST document the *Request sharing prohibition (T-88 documented branch)")

	execSrc, err := os.ReadFile("request_execute.go")
	require.NoError(t, err)
	assert.Contains(t, string(execSrc), "single-use",
		"the Execute GoDoc MUST document the single-use contract (T-88 documented branch)")
}

// TestCovTransport_SetTLSClientConfig_ExistingTransport covers the missing
// switch arm of client_transport.go SetTLSClientConfig (case
// *http.Transport): when the client already dispatches through an
// *http.Transport, cfg lands directly on it — no clone, no replacement of
// the transport object, and no other field is touched (11-api §2.2 F20,
// T-168). No wire request is issued, so no connection cleanup is needed.
func TestCovTransport_SetTLSClientConfig_ExistingTransport(t *testing.T) {
	c := New()
	first := &tls.Config{MinVersion: tls.VersionTLS12}
	c.SetTLSClientConfig(first) // case nil: installs a DefaultTransport clone
	tr, ok := c.httpClient.Transport.(*http.Transport)
	require.True(t, ok, "the nil arm MUST install an *http.Transport clone")
	assert.Same(t, first, tr.TLSClientConfig)

	second := &tls.Config{MinVersion: tls.VersionTLS13}
	assert.Same(t, c, c.SetTLSClientConfig(second), "the setter MUST keep chaining")
	assert.Same(t, tr, c.httpClient.Transport,
		"the existing *http.Transport MUST be kept — no re-clone (case *http.Transport)")
	assert.Same(t, second, tr.TLSClientConfig,
		"cfg MUST be passed through onto the existing transport (11-api §2.2)")
}

// TestCovTransport_SetTLSClientConfig_CapturesDirectBase covers the
// baseTransport-capture arm of SetTLSClientConfig's *http.Transport case when
// no setter captured the base yet: a directly-installed *http.Transport (the
// in-package injection path, baseTransport still nil) MUST be recorded as the
// undecorated chain base so a later Clone carries the TLS-configured transport
// instead of re-decorating a frozen chain (P0-1).
func TestCovTransport_SetTLSClientConfig_CapturesDirectBase(t *testing.T) {
	c := New()
	tr := &http.Transport{}
	c.baseTransport = nil       // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = tr // direct injection: baseTransport stays nil
	assert.Nil(t, c.baseTransport, "precondition: no setter captured the base yet")

	cfg := &tls.Config{MinVersion: tls.VersionTLS12} //nolint:gosec // test-only minimal TLS config
	assert.Same(t, c, c.SetTLSClientConfig(cfg))
	assert.Same(t, cfg, tr.TLSClientConfig, "cfg lands on the existing transport (11-api §2.2)")
	assert.Same(t, tr, c.baseTransport,
		"the existing *http.Transport is captured as the undecorated base (P0-1)")
}

// TestTransport_WrapTransport_NilIgnored is the P1-1① regression (L5
// code-quality report P1-1; hook spec §6.1.1 nil policy): WrapTransport(nil)
// MUST be ignored with a V(1) log — aligned with the eight hook registration
// APIs (client_hook.go logNilHook) — and MUST NOT be appended. Appending nil
// would make the first request panic on a nil func call inside buildTransport,
// escaping the engine (the report's computed evidence). A real wrapper
// registered alongside the ignored nil still builds and fires exactly once.
func TestTransport_WrapTransport_NilIgnored(t *testing.T) {
	m211ReleaseDefaultIdleConns(t)
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	c := newTestClient(t, srv)
	var calls atomic.Int32
	c.WrapTransport(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			calls.Add(1)
			return rt.RoundTrip(req)
		})
	})
	assert.Same(t, c, c.WrapTransport(nil), "WrapTransport(nil) keeps chaining (P1-1)")
	assert.Len(t, c.transportWrappers, 1,
		"the nil wrapper MUST NOT be appended (P1-1: a nil func would panic buildTransport)")

	// The request MUST NOT panic and MUST succeed through the real wrapper.
	resp, err := c.R().Get("/nil-wrapper")
	require.NoError(t, err, "a nil wrapper MUST NOT panic the request (P1-1)")
	require.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, int32(1), calls.Load(), "the real wrapper still fires exactly once")
}

// TestTransport_Build_PanicLeavesBuiltSet is the P1-1② regression: Build sets
// c.built BEFORE buildTransport runs, so even if a wrapper's construction
// panics, the client never enters the once-consumed-but-built==false limbo
// that (in the old order) permanently disabled the D-27 freeze guard. After
// the propagated panic, built is true and a later WrapTransport is rejected on
// the sticky deferred error channel — proving the freeze guard survived.
func TestTransport_Build_PanicLeavesBuiltSet(t *testing.T) {
	c := New()
	c.WrapTransport(func(http.RoundTripper) http.RoundTripper {
		panic("t-p1-1-construction-boom") // panics when buildTransport invokes it
	})

	require.False(t, c.built, "precondition: not built yet")
	require.Panics(t, func() { _ = c.Build() },
		"the wrapper construction panic propagates (Build has no recover guard)")
	assert.True(t, c.built,
		"P1-1②: built MUST be set even though buildTransport panicked — no limbo")

	// D-27 freeze guard intact: post-panic registration is rejected + recorded.
	c.WrapTransport(func(rt http.RoundTripper) http.RoundTripper { return rt })
	require.Error(t, c.err,
		"the freeze guard survived the panic: post-Build WrapTransport is rejected (D-27)")
	assert.Error(t, c.Build(),
		"Build is a no-op now (Once consumed by the panic) and reports the sticky error")
}

// TestTransport_SettersFrozenAfterBuild is the P1-3 regression (L5 spec-review
// report P1-3; hook spec §6.5.5): calling ANY CFG-002 transport setter after
// the Build freeze MUST record the sticky deferred error (c.err) + logr.Error,
// MUST NOT take effect, MUST NOT panic, and MUST NOT be silently ignored. The
// next Do() returns the recorded error. SetTransport is asserted in full
// (sticky c.err + no replacement + next-request error); the other four setters
// are asserted frozen (no-op, no transport mutation, still chaining).
func TestTransport_SettersFrozenAfterBuild(t *testing.T) {
	m211ReleaseDefaultIdleConns(t)
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	sink := &m211LogSink{}
	c := newTestClient(t, srv)
	c.logger = logr.New(sink)

	// Freeze the chain via the implicit Build on the first request.
	resp, err := c.R().Get("/freeze")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	require.True(t, c.built, "the first request froze the chain")
	require.Equal(t, int32(1), hits.Load())

	frozen := c.httpClient.Transport

	// SetTransport after Build: rejected, sticky c.err recorded, no effect.
	replacement := &m211MarkerRT{body: "must-not-install"}
	assert.Same(t, c, c.SetTransport(replacement), "the setter keeps chaining even when rejected")
	require.Error(t, c.err, "§6.5.5: post-Build SetTransport MUST record c.err")
	assert.Same(t, frozen, c.httpClient.Transport,
		"§6.5.5: the rejected SetTransport MUST NOT replace the frozen Transport")
	assert.NotSame(t, replacement, c.httpClient.Transport)
	assert.GreaterOrEqual(t, sink.countErrors(), 1,
		"§6.5.5: the rejection MUST be logged via logr.Error")

	// The next request returns the sticky deferred error and never hits the server.
	_, err2 := c.R().Get("/after-freeze")
	assert.ErrorIs(t, err2, c.err, "the next Do() returns the recorded error (§6.5.5, T-17)")
	assert.Equal(t, int32(1), hits.Load(), "no request reaches the server after the rejection")

	// The other four CFG-002 setters are equally frozen: each keeps chaining,
	// is a no-op, and leaves the transport untouched (first-error-wins keeps
	// c.err stable across the additional rejections).
	firstErr := c.err
	assert.Same(t, c, c.SetHTTPClient(&http.Client{}))
	assert.Same(t, c, c.SetTLSClientConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	assert.Same(t, c, c.SetCheckRedirect(func(*http.Request, []*http.Request) error { return nil }))
	assert.Same(t, c, c.SetCookieJar(nil))
	assert.Same(t, frozen, c.httpClient.Transport,
		"no frozen setter mutated the transport (P1-3)")
	assert.Same(t, firstErr, c.err, "c.err stays the first recorded error (first-error-wins)")
	assert.GreaterOrEqual(t, sink.countErrors(), 5,
		"§6.5.5: every rejected setter logs (MUST NOT silently ignore)")
}

// TestTransport_SetTLSClientConfig_ReplacedDefaultTransport is the P2-1
// regression (L5 code-quality report P2-1): http.DefaultTransport is a
// mutable global that APM/instrumentation libraries replace with non-
// *http.Transport wrappers. SetTLSClientConfig MUST NOT panic in that world
// (A7 "setter 永不 panic"): the comma-ok assertion keeps the transport nil
// so buildTransport falls back to the global DefaultTransport (10-arch
// §4.6), and the ignore event is logged via logr.Error. New() skips its
// private clone on the same replaced global (P2-11 comma-ok).
func TestTransport_SetTLSClientConfig_ReplacedDefaultTransport(t *testing.T) {
	orig := http.DefaultTransport
	stub := &m211MarkerRT{body: "replaced-global"}
	http.DefaultTransport = stub
	defer func() { http.DefaultTransport = orig }()

	sink := &m211LogSink{}
	c := New()
	assert.Nil(t, c.baseTransport,
		"P2-11: a replaced global leaves baseTransport nil (comma-ok false)")
	assert.False(t, c.ownsBaseTransport, "no resty-owned clone exists")
	c.SetLogger(logr.New(sink))

	cfg := &tls.Config{MinVersion: tls.VersionTLS12} //nolint:gosec // test-only minimal TLS config
	require.NotPanics(t, func() {
		assert.Same(t, c, c.SetTLSClientConfig(cfg), "the setter keeps chaining")
	}, "SetTLSClientConfig MUST NOT panic when the global was replaced (P2-1)")
	assert.Nil(t, c.httpClient.Transport,
		"the transport stays nil so buildTransport falls back to http.DefaultTransport")
	assert.Same(t, stub, c.buildTransport(),
		"buildTransport falls back to the (replaced) global DefaultTransport (10-arch §4.6)")
	assert.Equal(t, 1, sink.countErrors(),
		"the ignore event MUST be logged via logr.Error (hook spec §6.5.1)")
	assert.False(t, c.built, "the client stays unbuilt — no request was issued")
}

// TestTransport_SetTLSClientConfig_CustomRoundTripperIgnored covers the
// default arm added by the L5 recheck (§六 口径): a custom non-*http.Transport
// RoundTripper manages its own TLS configuration, so cfg is ignored and the
// ignore event is reported via logr.Error — hook spec §6.5.1 "否则记 Error()
// 并忽略", and deliberately NOT via recordDeferredError: the next request
// stays legal, so the sticky c.err channel MUST stay empty.
func TestTransport_SetTLSClientConfig_CustomRoundTripperIgnored(t *testing.T) {
	sink := &m211LogSink{}
	c := New()
	c.SetLogger(logr.New(sink))
	rt := &m211MarkerRT{body: "custom-rt"}
	c.SetTransport(rt)

	cfg := &tls.Config{MinVersion: tls.VersionTLS12} //nolint:gosec // test-only minimal TLS config
	require.NotPanics(t, func() {
		assert.Same(t, c, c.SetTLSClientConfig(cfg))
	}, "the setter never fails or panics (A7)")

	assert.Same(t, rt, c.httpClient.Transport,
		"cfg is ignored — the custom RoundTripper stays installed untouched")
	assert.Equal(t, 1, sink.countErrors(),
		"the ignore event MUST be logged via logr.Error (hook spec §6.5.1)")
	assert.Nil(t, c.err,
		"the deferred error channel MUST stay empty: the next request is legal (recheck §六)")

	// The client still works: the ignored cfg does not corrupt the transport.
	resp, err := c.R().Get("http://resty.invalid/custom-rt")
	require.NoError(t, err)
	assert.Equal(t, "custom-rt", resp.String())
}

// TestTransport_SetHTTPClient_NilIgnored is the F-B4 pin (V7 probe shape):
// SetHTTPClient(nil) MUST be ignored with a V(1) log line — aligned with the
// library-wide nil-registration policy (Use(nil), nil codec, P2-3) — keeping
// the httpClient in service, the captured base and the ownership flag
// untouched, and MUST NOT use the deferred error channel (A7: setters never
// fail; the client stays fully usable). Before the fix the nil was stored
// unconditionally, poisoning every httpClient dereference: execute/Build,
// Close, Clone and SetTLSClientConfig all panicked (V7 probe).
func TestTransport_SetHTTPClient_NilIgnored(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})

	sink := &m211LogSink{}
	c := newTestClient(t, srv)
	c.SetLogger(logr.New(sink))
	original := c.httpClient
	base := c.baseTransport

	assert.Same(t, c, c.SetHTTPClient(nil), "an ignored nil keeps chaining")
	assert.Same(t, original, c.httpClient,
		"F-B4: the nil MUST NOT be stored — the original httpClient stays in service")
	assert.Same(t, base, c.baseTransport, "the captured base stays untouched")
	assert.True(t, c.ownsBaseTransport,
		"the resty-owned base flag stays untouched (P2-11)")
	assert.Nil(t, c.err,
		"the nil rejection MUST NOT use the deferred error channel (A7/P2-3)")

	// The V(1) notice fired (P2-3 style, Use(nil) precedent).
	var sawNilNotice bool
	for _, e := range sink.snapshotEntries() {
		if !e.isError && e.level == 1 && e.msg == "resty: nil http.Client ignored" {
			sawNilNotice = true
		}
	}
	assert.True(t, sawNilNotice,
		"the ignored nil MUST be reported via a V(1) logr line (P2-3)")

	// The client stays fully usable: the request dispatches through the
	// ORIGINAL httpClient (V7: no panic, normal response).
	resp, err := c.R().Get("/after-nil")
	require.NoError(t, err, "F-B4: requests MUST keep working after SetHTTPClient(nil)")
	assert.Equal(t, "ok", resp.String())

	// Every httpClient-dereferencing lifecycle path stays panic-free (V7).
	require.NotPanics(t, func() {
		clone := c.Clone()
		assert.NotNil(t, clone.httpClient, "the clone derives from the intact httpClient")
	}, "Clone MUST NOT panic after SetHTTPClient(nil) (F-B4)")
	require.NotPanics(t, c.Close, "Close MUST NOT panic after SetHTTPClient(nil) (F-B4)")

	// SetTLSClientConfig on a fresh unbuilt nil-injected client: the poisoned
	// nil httpClient made the type switch dereference panic before the fix.
	c2 := New()
	c2.SetHTTPClient(nil)
	cfg := &tls.Config{MinVersion: tls.VersionTLS12} //nolint:gosec // test-only minimal TLS config
	require.NotPanics(t, func() {
		assert.Same(t, c2, c2.SetTLSClientConfig(cfg))
	}, "SetTLSClientConfig MUST NOT panic after SetHTTPClient(nil) (F-B4)")
	tr, ok := c2.httpClient.Transport.(*http.Transport)
	require.True(t, ok, "the nil branch installed a DefaultTransport clone carrying cfg")
	assert.Same(t, cfg, tr.TLSClientConfig)
}

// TestTransport_SetTLSClientConfig_InjectedDefaultTransportNotMutated is the
// F-B3 pin: injecting the GLOBAL http.DefaultTransport (via SetHTTPClient)
// and then calling SetTLSClientConfig MUST NOT mutate the global — before the
// fix the case-*http.Transport in-place pass-through wrote cfg (the audit
// probe: InsecureSkipVerify=true) onto the process-wide DefaultTransport,
// contradicting this setter's own "the global http.DefaultTransport itself is
// never mutated" contract. The fix clones first and installs the clone with
// the nil-branch semantics: cfg lands on a private resty-owned base while the
// global's TLSClientConfig stays exactly as the stdlib left it. No wire
// request is issued, so no connection cleanup is needed.
func TestTransport_SetTLSClientConfig_InjectedDefaultTransportNotMutated(t *testing.T) {
	c := New()
	c.SetHTTPClient(&http.Client{Transport: http.DefaultTransport})
	require.Same(t, http.DefaultTransport, c.baseTransport,
		"precondition: SetHTTPClient captured the global as the chain base")
	require.False(t, c.ownsBaseTransport,
		"precondition: a user-injected base is not resty-owned (P2-11)")

	dt, ok := http.DefaultTransport.(*http.Transport)
	require.True(t, ok, "this pin requires the stock *http.Transport global")
	// Stdlib lazy-init note (go1.26, empirically verified): the first
	// Clone()/request through the global transport runs net/http's http2
	// self-configuration (onceSetNextProtoDefaults), replacing a nil
	// TLSClientConfig with the stdlib's own &tls.Config{NextProtos:["h2",
	// "http/1.1"]} — New() above already triggered it via its private base
	// clone. The pin is therefore NOT "TLSClientConfig stays nil" but
	// "SetTLSClientConfig leaves the global pointer AND its fields
	// untouched": the pre-fix defect replaced the pointer wholesale with
	// cfg (audit V-probe: global InsecureSkipVerify turned true).
	before := dt.TLSClientConfig

	// The pollution detector: had the global been mutated, every TLS
	// connection in the process would silently skip verification.
	cfg := &tls.Config{InsecureSkipVerify: true} //nolint:gosec // pollution detector only; never used on the wire
	assert.Same(t, c, c.SetTLSClientConfig(cfg))

	assert.Same(t, before, dt.TLSClientConfig,
		"F-B3: the global http.DefaultTransport's TLSClientConfig MUST stay untouched")
	if before != nil {
		assert.False(t, before.InsecureSkipVerify,
			"F-B3: the global TLS config MUST NOT skip verification (the audit-probe pollution)")
	}
	assert.NotSame(t, cfg, dt.TLSClientConfig,
		"F-B3: cfg MUST never be installed on the global DefaultTransport")

	// cfg took effect on a private resty-owned clone, installed BOTH as the
	// transport in service and as the undecorated chain base — so a later
	// Build wraps the configured clone instead of dropping it (P0-1).
	cloned, ok := c.baseTransport.(*http.Transport)
	require.True(t, ok, "the clone is installed as the undecorated base (P0-1)")
	assert.NotSame(t, dt, cloned, "the base MUST be a private clone, never the global")
	assert.Same(t, cfg, cloned.TLSClientConfig,
		"cfg lands on the clone (11-api §2.2 pass-through semantics)")
	assert.Same(t, c.baseTransport, c.httpClient.Transport,
		"the clone is the transport in service: Build MUST wrap it, not the global")
	assert.True(t, c.ownsBaseTransport,
		"resty created the clone ⇒ Close's direct sweep owns its pool (P2-11)")
}
