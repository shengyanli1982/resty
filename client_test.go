package resty

// Client unit tests (M1-11).
//
// Assertion SSOT: docs/design/14-testing-strategy.md §3.2.1 T-93~T-102 and
// docs/design/11-api-design.md §2 (Client API semantics); test infrastructure
// helpers come from testutil_test.go (contract C-12).
//
// Coverage note: T-102 (TestClient_Build_Idempotent) is intentionally absent
// from this file. Build() is delivered in M2 (20-development-roadmap.md §M2:
// client_transport.go "Build() 固化 (sync.Once)"); the current M1 tree has no
// Build method (transport.go only provides the unexported buildTransport), so
// the case cannot be written against the M1 API surface. Escalated to the
// Orchestrator as a roadmap §3.3 vs §M2 scope conflict; the case lands with
// M2-06.

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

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
// JSON codec registered).
func TestClient_New_Defaults(t *testing.T) {
	c := New()

	assert.Equal(t, "", c.baseURL)
	require.NotNil(t, c.httpClient)
	assert.Equal(t, logr.Discard(), c.logger)
	assert.True(t, c.reverseResponseHooks)
	assert.Equal(t, 0, c.retryCount)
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
// buffered body is at most 10 bytes. The Truncated() getter proposed by the
// table does not exist in the delivered API (Orchestrator ruling), so the
// truncation is asserted through String()/Bytes() lengths: exactly 10 of the
// 100 sent bytes are buffered.
func TestClient_BodyLimit_ResponseExceed(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("b", 100)))
	})

	c := New().SetBaseURL(srv.URL).SetResponseBodyLimit(10)
	t.Cleanup(releaseDefaultIdleConns)

	resp, err := c.R().Get("/big")
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.LessOrEqual(t, len(resp.Bytes()), 10)
	// Truncation actually happened (100 bytes sent, only the limit buffered).
	assert.Len(t, resp.Bytes(), 10)
	assert.Len(t, resp.String(), 10)
}
