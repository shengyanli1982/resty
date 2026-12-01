package resty

// Response getter unit tests (M1-14).
//
// Assertion SSOT: docs/design/14-testing-strategy.md §3.2.6 (T-147~T-149,
// T-153) and docs/design/11-api-design.md §4.1 plus §1 principle A2 (every
// getter returns the zero value of its type on a Response without an
// underlying *http.Response). Body-access cases (T-150~T-152) live in
// response_body_test.go per 14-testing §7.
//
// Shared helpers come from testutil_test.go (contract C-12); file-local
// helpers carry the respTest prefix because parallel test waves write into
// this same package.

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// respTestReleaseIdleConns sweeps the GLOBAL http.DefaultTransport idle pool
// (stdlib/fallback transports). Registered via t.Cleanup by every test in
// this file that issues a real request so the package-wide goleak guard
// (leak_test.go) sees no leftover transport goroutines; P2-11 note: a default
// New() client pools on its own private clone, released via newTestClient's
// t.Cleanup(c.Close). Local to this file per the M1-14 dispatch (no
// cross-file references to other workers' private helpers).
func respTestReleaseIdleConns() {
	http.DefaultTransport.(*http.Transport).CloseIdleConnections()
}

// respTestStatusHandler replies with the HTTP status code encoded in the
// request path (GET /404 -> 404), the §4.2 "non-2xx status" fault injection.
// Redirect statuses are deliberately sent WITHOUT a Location header so
// net/http returns them as-is instead of following them (T-149 needs to
// observe the raw 301).
func respTestStatusHandler(w http.ResponseWriter, r *http.Request) {
	code, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/"))
	if err != nil {
		code = http.StatusBadRequest
	}
	w.WriteHeader(code)
}

// TestResponse_NilSafeGetters is T-147: a zero-value *Response — the shape
// the engine produces on extreme error paths — MUST answer every getter with
// the zero value of its type instead of panicking (11-api §1 A2; 14-testing
// T-147 pins StatusCode()==0, Header() non-nil empty, String()=="" and
// IsSuccess()==false). The sweep below is exhaustive over the M1 getter set
// (11-api §4.1/§4.2/§4.3) per the M1-14 dispatch.
func TestResponse_NilSafeGetters(t *testing.T) {
	resp := &Response{}

	// Status line and protocol (11-api §4.1).
	assert.Equal(t, 0, resp.StatusCode())
	assert.Equal(t, "", resp.Status())
	assert.Equal(t, "", resp.Proto())

	// Header MUST be non-nil and empty so that lookups stay safe on error
	// paths (11-api §4.1, T-147).
	header := resp.Header()
	require.NotNil(t, header)
	assert.Empty(t, header)

	// No underlying response -> no cookies (11-api §4.1, A2).
	assert.Nil(t, resp.Cookies())

	// Status classification (11-api §4.1): IsSuccess is the 2xx judgment and
	// IsError the non-2xx judgment; status 0 is not 2xx, so the zero-value
	// Response reads as erroneous (T-147: IsSuccess()==false).
	assert.False(t, resp.IsSuccess())
	assert.True(t, resp.IsError())

	// Back-reference and raw access (11-api §4.1, A2).
	assert.Nil(t, resp.Request())
	assert.Nil(t, resp.RawResponse())
	assert.True(t, resp.ReceivedAt().IsZero())
	// Elapsed (hook spec §4.2.3) reads 0 when no round trip completed (A2).
	assert.Zero(t, resp.Elapsed())

	// Body accessors (11-api §4.2): nothing was buffered and there is no
	// underlying body (T-147: String()=="").
	assert.Equal(t, "", resp.String())
	assert.Nil(t, resp.Bytes())
	assert.Nil(t, resp.RawBody())
	// Body() MUST stay safely readable as empty (bytes.Reader over the empty
	// buffer) rather than panic (A2).
	bodyData, err := io.ReadAll(resp.Body())
	require.NoError(t, err)
	assert.Empty(t, bodyData)

	// Decode slots (11-api §4.3): SetResult/SetError were never called.
	assert.Nil(t, resp.Result())
	assert.Nil(t, resp.Error())
}

// TestResponse_IsSuccess_2xx is T-148: for 200/201/204 responses IsSuccess()
// MUST be true and IsError() MUST be false (11-api §4.1).
func TestResponse_IsSuccess_2xx(t *testing.T) {
	srv := newTestServer(t, respTestStatusHandler)
	c := newTestClient(t, srv)
	t.Cleanup(respTestReleaseIdleConns)

	for _, code := range []int{http.StatusOK, http.StatusCreated, http.StatusNoContent} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			resp, err := c.R().Get("/" + strconv.Itoa(code))
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.Equal(t, code, resp.StatusCode())

			assert.True(t, resp.IsSuccess())
			assert.False(t, resp.IsError())
		})
	}
}

// TestResponse_IsError_Non2xx is T-149: for 301/400/500 responses IsError()
// MUST be true and IsSuccess() MUST be false (11-api §4.1: IsError is the
// non-2xx judgment, covering 3xx redirects that were not followed). With the
// default configuration (SetErrorOnNon2xx off) the execute call itself
// returns err == nil for these statuses (11-api §2.2).
func TestResponse_IsError_Non2xx(t *testing.T) {
	srv := newTestServer(t, respTestStatusHandler)
	c := newTestClient(t, srv)
	t.Cleanup(respTestReleaseIdleConns)

	for _, code := range []int{http.StatusMovedPermanently, http.StatusBadRequest, http.StatusInternalServerError} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			resp, err := c.R().Get("/" + strconv.Itoa(code))
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.Equal(t, code, resp.StatusCode())

			assert.True(t, resp.IsError())
			assert.False(t, resp.IsSuccess())
		})
	}
}

// TestResponse_Request_BackReference is T-153: resp.Request() MUST return the
// *Request that originated the response (11-api §4.1 reverse reference).
func TestResponse_Request_BackReference(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	t.Cleanup(respTestReleaseIdleConns)

	req := c.R()
	resp, err := req.Get("/back-reference")
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.Same(t, req, resp.Request(),
		"Request() MUST return the originating *Request (11-api §4.1)")
}

// TestResponse_Elapsed_RoundTripDuration verifies Elapsed() reports the
// per-attempt RoundTrip duration (hook spec §4.2.3 "本轮 RoundTrip 耗时"): a
// response from a server that delays ~30ms reports an elapsed of at least that
// delay, and the value is already settled when HK-002 OnAfterResponse fires
// (UC-02/UC-03 latency observation, P1-1).
func TestResponse_Elapsed_RoundTripDuration(t *testing.T) {
	const delay = 30 * time.Millisecond
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(delay)
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	t.Cleanup(respTestReleaseIdleConns)

	// HK-002 reads Elapsed() while the attempt is still in flight; the engine
	// stamps resp.elapsed before dispatching the hook (middleware.go).
	var hookElapsed time.Duration
	c.OnAfterResponse(func(_ context.Context, _ *Request, resp *Response) error {
		hookElapsed = resp.Elapsed()
		return nil
	})

	resp, err := c.R().Get("/slow")
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.GreaterOrEqual(t, resp.Elapsed(), delay,
		"Elapsed() MUST cover at least the server-side delay (RoundTrip duration)")
	assert.Less(t, resp.Elapsed(), 5*time.Second,
		"Elapsed() MUST stay bounded (monotonic subtraction, no wall-clock drift)")

	// The hook observed the same settled, non-zero value the caller reads.
	assert.GreaterOrEqual(t, hookElapsed, delay,
		"HK-002 MUST observe a settled Elapsed() (hook spec §4.2.3 precondition)")
	assert.Equal(t, resp.Elapsed(), hookElapsed,
		"HK-002 and the caller read the same immutable Elapsed()")
}
