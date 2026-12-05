package resty

// Client unit tests (M1-11).
//
// Assertion SSOT: docs/design/14-testing-strategy.md §3.2.1 T-93~T-102 and
// docs/design/11-api-design.md §2 (Client API semantics); test infrastructure
// helpers come from testutil_test.go (contract C-12).
//
// Coverage note: T-102 (TestClient_Build_Idempotent) is intentionally absent
// from this file. It was written at the M1 wave, when the tree had no Build
// method (transport.go only provided the unexported buildTransport); the case
// landed with M2-06 in client_transport_test.go, next to the Build API it
// exercises.

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// releaseDefaultIdleConns releases idle keep-alive connections so the
// package-wide goleak guard (leak_test.go) sees no leftover transport
// goroutines. P2-11 migration: a New() client pools connections on its OWN
// private transport clone, so every client that dispatched real requests is
// passed here and closed — Close releases exactly that client's pool (it is
// idempotent, and safe for clients that never touched the network). The
// trailing global http.DefaultTransport sweep remains as the safety net for
// stdlib clients and fallback-path transports that still share the global
// pool. Local to this file (C-12: no testutil_test.go signature changes).
func releaseDefaultIdleConns(clients ...*Client) {
	for _, c := range clients {
		if c != nil {
			c.Close()
		}
	}
	http.DefaultTransport.(*http.Transport).CloseIdleConnections()
}

// TestClient_New_Defaults is T-93: New() produces the documented defaults
// (14-testing §3.2.1; 11-api §2.1: httpClient=&http.Client{},
// logger=logr.Discard(), reverseResponseHooks=true, retryCount=0, built-in
// JSON codec registered; allowHostOverride=true per hook spec §7.1 / D-37).
func TestClient_New_Defaults(t *testing.T) {
	c := New()

	assert.Equal(t, "", c.baseURL)
	require.NotNil(t, c.httpClient)
	assert.Equal(t, logr.Discard(), c.logger)
	assert.True(t, c.reverseResponseHooks)
	assert.Equal(t, 0, c.retryCount)
	assert.True(t, c.allowHostOverride,
		"hook spec §7.1 (D-37): SetAllowHostOverride defaults to true; the SSRF gate is opt-in")
	// "encoders 含 application/json" (T-93); the built-in JSON Codec covers
	// both directions per 11-api §2.1 ("内建 JSON Codec 已注册").
	assert.Contains(t, c.encoders, "application/json")
	assert.Contains(t, c.decoders, "application/json")
}

// TestClient_SetBaseURL_RelativeJoin is T-95: a relative request URL is
// joined onto the base URL, "http://x.com/api" + "/users" ->
// "http://x.com/api/users" (11-api §2.2).
func TestClient_SetBaseURL_RelativeJoin(t *testing.T) {
	var gotURL atomic.Pointer[string]
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		u := r.URL.String()
		gotURL.Store(&u)
		w.WriteHeader(http.StatusOK)
	})
	// The spec URL "http://x.com/api" is mapped onto the local test server;
	// the join semantics under test are baseURL-with-path + relative URL.
	c := New().SetBaseURL(srv.URL + "/api")
	// A default New() client dispatches through its OWN private transport
	// clone (P2-11); release that pool so the package-wide goleak guard
	// (leak_test.go) stays green.
	t.Cleanup(func() { releaseDefaultIdleConns(c) })

	resp, err := c.R().Get("/users")
	require.NoError(t, err)
	require.NotNil(t, resp)

	got := gotURL.Load()
	require.NotNil(t, got, "server never received the request")
	assert.Equal(t, "/api/users", *got)
}

// TestClient_SetBaseURL_AbsoluteURLOverride is T-96: an absolute request URL
// bypasses the base URL entirely (11-api §3.7 / buildURL semantics).
func TestClient_SetBaseURL_AbsoluteURLOverride(t *testing.T) {
	var baseHits, targetHits atomic.Int32
	var gotURL atomic.Pointer[string]

	baseSrv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		baseHits.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	targetSrv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		u := r.URL.String()
		gotURL.Store(&u)
		w.WriteHeader(http.StatusOK)
	})

	c := New().SetBaseURL(baseSrv.URL)
	t.Cleanup(func() { releaseDefaultIdleConns(c) })

	// Spec: baseURL="http://x.com" + Get("http://y.com/z") -> request goes
	// to http://y.com/z; targetSrv plays the role of y.com.
	resp, err := c.R().Get(targetSrv.URL + "/z")
	require.NoError(t, err)
	require.NotNil(t, resp)

	got := gotURL.Load()
	require.NotNil(t, got, "target server never received the request")
	assert.Equal(t, "/z", *got)
	assert.Equal(t, int32(1), targetHits.Load())
	assert.Equal(t, int32(0), baseHits.Load(), "base URL server MUST NOT be hit")
}

// TestClient_SetHeader_GlobalDefault is T-97: client-level headers are sent
// when the request sets nothing, and request-level headers win for the same
// key (11-api §2.2 dst-wins merge).
func TestClient_SetHeader_GlobalDefault(t *testing.T) {
	var gotXA atomic.Pointer[string]
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		v := r.Header.Get("X-A")
		gotXA.Store(&v)
		w.WriteHeader(http.StatusOK)
	})

	c := New().SetBaseURL(srv.URL).SetHeader("X-A", "1")
	t.Cleanup(func() { releaseDefaultIdleConns(c) })

	// Request without X-A: the client default MUST reach the wire.
	resp, err := c.R().Get("/default")
	require.NoError(t, err)
	require.NotNil(t, resp)
	got := gotXA.Load()
	require.NotNil(t, got)
	assert.Equal(t, "1", *got)

	// Request setting X-A itself: the request value MUST override.
	resp, err = c.R().SetHeader("X-A", "2").Get("/override")
	require.NoError(t, err)
	require.NotNil(t, resp)
	got = gotXA.Load()
	require.NotNil(t, got)
	assert.Equal(t, "2", *got)
}

// TestClient_SetErrorOnNon2xx is T-98: with SetErrorOnNon2xx(true) a 404
// response MUST produce a non-nil error alongside a non-nil *Response
// (11-api §2.2).
func TestClient_SetErrorOnNon2xx(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})

	c := New().SetBaseURL(srv.URL).SetErrorOnNon2xx(true)
	t.Cleanup(func() { releaseDefaultIdleConns(c) })

	resp, err := c.R().Get("/missing")
	assert.Error(t, err)
	assert.NotNil(t, resp)
}

// TestClient_SetErrorOnNon2xx_False is T-99: with SetErrorOnNon2xx(false) a
// 404 returns err == nil and the status surfaces via resp.IsError()
// (11-api §2.2 default semantics).
func TestClient_SetErrorOnNon2xx_False(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})

	c := New().SetBaseURL(srv.URL).SetErrorOnNon2xx(false)
	t.Cleanup(func() { releaseDefaultIdleConns(c) })

	resp, err := c.R().Get("/missing")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.True(t, resp.IsError())
}

// TestClient_BodyLimit_RequestExceed is T-100: a 20-byte body against
// SetRequestBodyLimit(10) MUST short-circuit with an error and MUST NOT send
// the request (11-api §2.2).
func TestClient_BodyLimit_RequestExceed(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	c := New().SetBaseURL(srv.URL).SetRequestBodyLimit(10)
	t.Cleanup(func() { releaseDefaultIdleConns(c) })

	// A string body is raw pass-through bytes (11-api §3.2), exactly 20 bytes.
	resp, err := c.R().SetBody(strings.Repeat("a", 20)).Post("/upload")
	assert.Error(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, int32(0), hits.Load(), "request MUST NOT reach the server")
}

// TestClient_BodyLimit_ResponseExceed is T-101: with
// SetResponseBodyLimit(10) a 100-byte response body MUST be truncated so the
// buffered body is at most 10 bytes and resp.Truncated() reports true (hook
// spec §5.3; the D-26 getter). Truncation is asserted directly through
// Truncated() plus the String()/Bytes() lengths: exactly 10 of the 100 sent
// bytes are buffered.
func TestClient_BodyLimit_ResponseExceed(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("b", 100)))
	})

	c := New().SetBaseURL(srv.URL).SetResponseBodyLimit(10)
	t.Cleanup(func() { releaseDefaultIdleConns(c) })

	resp, err := c.R().Get("/big")
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.True(t, resp.Truncated(), "hook spec §5.3: the limit cut MUST set Truncated()")
	assert.LessOrEqual(t, len(resp.Bytes()), 10)
	// Truncation actually happened (100 bytes sent, only the limit buffered).
	assert.Len(t, resp.Bytes(), 10)
	assert.Len(t, resp.String(), 10)
}

// ---------------------------------------------------------------------------
// M3-G coverage wave (cov* prefix): zero-coverage Client setters and
// convenience verbs. Assertion SSOT: 11-api §2.2 (setter semantics, A7
// setters never validate) and §2.6 (shorthand verbs).
// ---------------------------------------------------------------------------

// TestCovClient_SetHeaders covers client.go SetHeaders including both
// lazy-init arms: the header map is created on first use and each given key
// replaces its previous value (merge semantics match SetHeader, 11-api §2.2).
func TestCovClient_SetHeaders(t *testing.T) {
	c := New()
	assert.Nil(t, c.headers, "New() leaves the header map lazily uninitialized (12-perf §2.1)")

	ret := c.SetHeaders(map[string]string{"X-Cov-A": "1"})
	assert.Same(t, c, ret, "SetHeaders MUST return the receiver for chaining")
	assert.Equal(t, "1", c.headers.Get("X-Cov-A"))

	// Second call on the initialized map: same-key replace + new-key insert.
	c.SetHeaders(map[string]string{"X-Cov-A": "2", "X-Cov-B": "3"})
	assert.Equal(t, "2", c.headers.Get("X-Cov-A"), "SetHeaders MUST replace the value of an existing key")
	assert.Equal(t, "3", c.headers.Get("X-Cov-B"))
}

// TestCovClient_SetQueryParams covers client.go SetQueryParams including the
// lazy-init arm: the url.Values map is created on first use and each key
// replaces its previous value (11-api §2.2, 12-perf §2.1).
func TestCovClient_SetQueryParams(t *testing.T) {
	c := New()
	assert.Nil(t, c.queryParams)

	ret := c.SetQueryParams(map[string]string{"cov_a": "1"})
	assert.Same(t, c, ret, "SetQueryParams MUST return the receiver for chaining")
	assert.Equal(t, "1", c.queryParams.Get("cov_a"))

	c.SetQueryParams(map[string]string{"cov_a": "2", "cov_b": "3"})
	assert.Equal(t, "2", c.queryParams.Get("cov_a"), "an existing key MUST be replaced")
	assert.Equal(t, "3", c.queryParams.Get("cov_b"))
}

// TestCovClient_SetCookies covers client.go SetCookies: multiple default
// cookies are appended to the client-level slice (11-api §2.2) and stack
// with the single-cookie setter.
func TestCovClient_SetCookies(t *testing.T) {
	c := New()
	ck1 := &http.Cookie{Name: "cov_a", Value: "1"}
	ck2 := &http.Cookie{Name: "cov_b", Value: "2"}

	ret := c.SetCookies([]*http.Cookie{ck1, ck2})
	assert.Same(t, c, ret, "SetCookies MUST return the receiver for chaining")
	assert.Equal(t, []*http.Cookie{ck1, ck2}, c.cookies)

	ck3 := &http.Cookie{Name: "cov_c", Value: "3"}
	c.SetCookie(ck3)
	assert.Equal(t, []*http.Cookie{ck1, ck2, ck3}, c.cookies, "SetCookies and SetCookie MUST stack")
}

// TestCovClient_SetSlowHookThreshold covers client.go SetSlowHookThreshold:
// the value is stored as-is (A7: the setter never validates) and the call is
// chainable (11-api §2.2 behavior escape switch; 12-perf §4.3 timing cost).
func TestCovClient_SetSlowHookThreshold(t *testing.T) {
	c := New()
	ret := c.SetSlowHookThreshold(250 * time.Millisecond)
	assert.Same(t, c, ret)
	assert.Equal(t, 250*time.Millisecond, c.slowHookThreshold)
}

// TestCovClient_ComposeWaitTimeBackoff_MaxWaitOnly covers the missing arm of
// client.go composeWaitTimeBackoff: setting retryMaxWaitTime ALONE (while
// retryWaitTime is still zero) MUST select the defaultRetryWaitTime lower
// bound and install a working jitter backoff capped by the configured max.
func TestCovClient_ComposeWaitTimeBackoff_MaxWaitOnly(t *testing.T) {
	c := New()
	c.SetRetryMaxWaitTime(20 * time.Millisecond)
	require.NotNil(t, c.backoffFunc, "the wait setter MUST install the composed backoff")

	d := c.backoffFunc(1, nil, nil)
	assert.GreaterOrEqual(t, d, time.Duration(0))
	assert.LessOrEqual(t, d, 20*time.Millisecond,
		"the composed wait MUST respect the configured retryMaxWaitTime cap")
}

// TestCovClient_ConvenienceVerbs covers the client.go shorthand verbs
// Put/Patch/Delete/Head/Options: each MUST dispatch its HTTP method over the
// wire (11-api §2.6). The server records the observed method per call —
// HEAD is included even though its response carries no body.
func TestCovClient_ConvenienceVerbs(t *testing.T) {
	var gotMethod atomic.Pointer[string]
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		m := r.Method
		gotMethod.Store(&m)
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv) // its cleanup closes the private pool (P2-11)

	verbs := []struct {
		method string
		call   func(string) (*Response, error)
	}{
		{http.MethodPut, c.Put},
		{http.MethodPatch, c.Patch},
		{http.MethodDelete, c.Delete},
		{http.MethodHead, c.Head},
		{http.MethodOptions, c.Options},
	}
	for _, v := range verbs {
		resp, err := v.call("/cov-verb")
		require.NoError(t, err, "the %s shorthand MUST succeed", v.method)
		require.NotNil(t, resp)
		assert.Equal(t, http.StatusOK, resp.StatusCode(), "%s shorthand", v.method)
		require.NotNil(t, gotMethod.Load(), "%s shorthand MUST reach the server", v.method)
		assert.Equal(t, v.method, *gotMethod.Load(),
			"the wire method MUST match the shorthand (11-api §2.6)")
	}
}

// TestClient_ConfigSettersFrozenAfterBuild is the client.go face of the P1-3
// closure (L5 recheck report #4 NOT-CLOSED → fix_actions ①/②; hook spec
// §6.5.5 — SetTimeout is a CFG-002 member named at spec L648/L1028 — plus
// §6.6 for CFG-001/CFG-003 and §6.4.2a for the two escape switches): after
// the Build freeze, calling ANY of the seven client.go configuration setters
// MUST record the sticky deferred error (c.err) + logr.Error, MUST NOT take
// effect, MUST NOT panic and MUST NOT be silently ignored; the next Do()
// returns the recorded error. Mirrors TestTransport_SettersFrozenAfterBuild
// (the five transport setters) and completes the 12-setter P1-3 evidence
// list of the spec-review report.
func TestClient_ConfigSettersFrozenAfterBuild(t *testing.T) {
	m211ReleaseDefaultIdleConns(t)
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	sink := &m211LogSink{}
	rec := &metRecorder{}
	c := newTestClient(t, srv)
	// Construction-phase values the frozen state must keep after every
	// rejected setter call below (the "配置未生效" assertion baseline).
	c.SetTimeout(time.Minute).
		SetTotalTimeout(2 * time.Minute).
		SetRetryTimeout(3 * time.Minute).
		SetMetricsRecorder(rec)
	c.logger = logr.New(sink) // direct field: the sink must count the rejections

	// Freeze the configuration via the implicit Build on the first request.
	resp, err := c.R().Get("/freeze")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	require.True(t, c.built, "the first request froze the configuration")
	require.Equal(t, int32(1), hits.Load())

	frozenLogger := c.logger

	// SetTimeout — the CFG-002 member the hook spec names explicitly — leads
	// the matrix: rejected, sticky c.err recorded, value untouched, logged.
	assert.Same(t, c, c.SetTimeout(time.Millisecond),
		"a rejected setter MUST keep chaining (A7)")
	require.Error(t, c.err, "§6.5.5: post-Build SetTimeout MUST record c.err")
	assert.Equal(t, time.Minute, c.requestTimeout,
		"§6.5.5: the rejected SetTimeout MUST NOT rewrite the frozen value")
	assert.Contains(t, c.err.Error(), "resty: SetTimeout after Build has no effect",
		"the rejection message keeps the resty: <setter> house style")
	assert.Contains(t, c.err.Error(), "the client configuration is frozen",
		"the reason clause is generalized for the non-transport setters (P1-3 fix_actions ①)")
	assert.Contains(t, c.err.Error(), "Clone",
		"the remedy clause points at the §6.4.4 escape path")
	assert.GreaterOrEqual(t, sink.countErrors(), 1,
		"§6.5.5: the rejection MUST be logged via logr.Error")

	// The next request returns the sticky deferred error and never hits the
	// server (§6.5.5: "在下次 Do() 返回该 error", T-17).
	_, err2 := c.R().Get("/after-freeze")
	assert.ErrorIs(t, err2, c.err, "the next Do() returns the recorded error")
	assert.Equal(t, int32(1), hits.Load(), "no request reaches the server after the rejection")

	// The remaining six setters are equally frozen: each keeps chaining, is a
	// no-op on its field, and every rejection logs (first-error-wins keeps
	// c.err stable across the additional rejections, recordDeferredError).
	firstErr := c.err
	assert.Same(t, c, c.SetTotalTimeout(time.Millisecond))
	assert.Same(t, c, c.SetRetryTimeout(time.Millisecond))
	assert.Same(t, c, c.SetLogger(logr.Discard()))
	assert.Same(t, c, c.SetMetricsRecorder(nil))
	assert.Same(t, c, c.SetReverseResponseHooks(!c.reverseResponseHooks))
	assert.Same(t, c, c.SetRetryConditionExhaustive(!c.retryConditionExhaustive))

	assert.Equal(t, 2*time.Minute, c.totalTimeout,
		"SetTotalTimeout is frozen (P1-3 evidence list)")
	assert.Equal(t, 3*time.Minute, c.retryTimeout,
		"SetRetryTimeout is frozen (P1-3 evidence list)")
	assert.Equal(t, frozenLogger, c.logger,
		"SetLogger is frozen (§6.6 applies the §6.5.5 contract to CFG-003)")
	assert.Same(t, rec, c.metricsRecorder,
		"SetMetricsRecorder is frozen (§6.6 applies the §6.5.5 contract to CFG-001)")
	assert.True(t, c.reverseResponseHooks,
		"SetReverseResponseHooks is frozen (§6.4.2a: 固化后只读; New default true)")
	assert.False(t, c.retryConditionExhaustive,
		"SetRetryConditionExhaustive is frozen (§6.4.2a: 固化后只读; default false)")
	assert.Same(t, firstErr, c.err, "c.err stays the first recorded error (first-error-wins)")
	assert.GreaterOrEqual(t, sink.countErrors(), 7,
		"§6.5.5: every rejected setter logs (MUST NOT silently ignore)")

	// Build reports the same sticky error (§6.5.5 deferred channel, T-17).
	assert.ErrorIs(t, c.Build(), firstErr, "Build keeps returning the sticky error")
}

// TestClient_SetSlowHookThresholdFrozenAfterBuild is the ERC3 F-3 pin (QA
// report §F-3): SetSlowHookThreshold is the third member of the 11-api §2.2
// behavior escape-switch family, so the family contract (hook spec §6.4.2a
// "固化后只读") requires the same Build freeze as its siblings
// SetReverseResponseHooks/SetRetryConditionExhaustive — the hook engine reads
// slowHookThreshold lock-free on the dispatch hot path (hook_engine.go:85
// hookTimerStart), and a post-Build write would be a silent A5 data race.
// After the freeze the call MUST record the sticky deferred error (c.err) +
// logr.Error, MUST NOT take effect and MUST keep chaining; the next Do()
// returns the recorded error.
func TestClient_SetSlowHookThresholdFrozenAfterBuild(t *testing.T) {
	m211ReleaseDefaultIdleConns(t)
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	sink := &m211LogSink{}
	c := newTestClient(t, srv)
	c.SetSlowHookThreshold(50 * time.Millisecond) // construction-phase baseline
	c.logger = logr.New(sink)                      // direct field: the sink must count the rejection

	// Freeze the configuration via the implicit Build on the first request.
	resp, err := c.R().Get("/freeze")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	require.True(t, c.built, "the first request froze the configuration")
	require.Equal(t, int32(1), hits.Load())

	// Post-freeze call: rejected, sticky c.err recorded, value untouched,
	// logged, chaining preserved — the §6.4.2a family contract.
	assert.Same(t, c, c.SetSlowHookThreshold(time.Hour),
		"a rejected setter MUST keep chaining (A7)")
	require.Error(t, c.err, "§6.4.2a: post-Build SetSlowHookThreshold MUST record c.err")
	assert.Equal(t, 50*time.Millisecond, c.slowHookThreshold,
		"§6.4.2a: the rejected SetSlowHookThreshold MUST NOT rewrite the frozen value")
	assert.Contains(t, c.err.Error(), "resty: SetSlowHookThreshold after Build has no effect",
		"the rejection message keeps the resty: <setter> house style")
	assert.Contains(t, c.err.Error(), "the client configuration is frozen",
		"the reason clause matches the client.go config-setter family (P1-3)")
	assert.GreaterOrEqual(t, sink.countErrors(), 1,
		"§6.1.3: the rejection MUST be logged via logr.Error")

	// The next request returns the sticky deferred error and never hits the
	// server (§6.5.5: "在下次 Do() 返回该 error", T-17).
	_, err2 := c.R().Get("/after-freeze")
	assert.ErrorIs(t, err2, c.err, "the next Do() returns the recorded error")
	assert.Equal(t, int32(1), hits.Load(), "no request reaches the server after the rejection")
}

// TestClient_New_PrivateTransportClone is the P2-11 pin (L5 spec-review
// P2-11, hook spec CFG-002 "调优克隆"): every New() client owns a PRIVATE
// clone of http.DefaultTransport as its chain base — two clients never share
// a pool, and the global DefaultTransport is never used directly, so Close
// can no longer affect other in-process users of the global transport.
func TestClient_New_PrivateTransportClone(t *testing.T) {
	c1 := New()
	c2 := New()

	tr1, ok1 := c1.baseTransport.(*http.Transport)
	tr2, ok2 := c2.baseTransport.(*http.Transport)
	require.True(t, ok1, "New() seeds baseTransport with an *http.Transport clone (P2-11)")
	require.True(t, ok2)
	assert.NotSame(t, http.DefaultTransport, http.RoundTripper(tr1),
		"the base MUST NOT be the global http.DefaultTransport itself")
	assert.NotSame(t, tr1, tr2, "each New() client owns a SEPARATE pool (P2-11)")
	assert.True(t, c1.ownsBaseTransport, "the New() clone is resty-owned (Close sweeps it)")
	assert.Nil(t, c1.httpClient.Transport,
		"httpClient.Transport stays nil until Build installs the chain")
}
