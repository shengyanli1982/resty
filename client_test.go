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

// releaseDefaultIdleConns closes the idle keep-alive connections pooled by
// http.DefaultTransport, the transport a default New() client dispatches
// through. Registered via t.Cleanup by every test that issues a request so
// the package-wide goleak guard (leak_test.go) sees no leftover transport
// goroutines. Local to this file (C-12: no testutil_test.go changes).
func releaseDefaultIdleConns() {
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
	// A Client with the default (nil) transport dispatches through
	// http.DefaultTransport; release the pooled connections so the
	// package-wide goleak guard (leak_test.go) stays green.
	t.Cleanup(releaseDefaultIdleConns)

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
	t.Cleanup(releaseDefaultIdleConns)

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
	t.Cleanup(releaseDefaultIdleConns)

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
	t.Cleanup(releaseDefaultIdleConns)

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
	t.Cleanup(releaseDefaultIdleConns)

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
	t.Cleanup(releaseDefaultIdleConns)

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
	t.Cleanup(releaseDefaultIdleConns)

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
	c := newTestClient(t, srv)
	t.Cleanup(releaseDefaultIdleConns)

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
