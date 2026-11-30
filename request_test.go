package resty

// Tests for the Request setters and the result/error decode targets.
//
// SSOT: docs/design/14-testing-strategy.md §3.2 (T-103, T-110~T-112) and
// docs/design/11-api-design.md §3.1~§3.2. Assertions follow the spec tables
// only. Unexported fields are read directly because the unit tests live in
// package resty (14-testing §2.1) and the lazy-init guarantees are only
// observable at field level (12-perf §2.1, M1-12 task card).

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// reqTestEcho mirrors the JSON document produced by echoHandler
// (testutil_test.go, frozen helper contract C-12).
type reqTestEcho struct {
	Method  string              `json:"method"`
	URL     string              `json:"url"`
	Headers map[string][]string `json:"headers"`
	Body    string              `json:"body"`
}

// reqTestUser is a sample payload for body encoding and result decoding.
type reqTestUser struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

// reqTestAPIError is a sample payload for error decoding.
type reqTestAPIError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// newReqTestClient returns a Client pointed at srv (via the frozen
// testutil_test.go helper) and registers idle-connection cleanup so the
// package-wide goleak guard (leak_test.go) stays green: New() pools keep-alive
// connections on http.DefaultTransport and these tests never call Close
// (landed in M3-04), so the idle connections are closed directly.
func newReqTestClient(t *testing.T, srv *httptest.Server) *Client {
	t.Helper()
	c := newTestClient(t, srv)
	t.Cleanup(func() {
		http.DefaultTransport.(*http.Transport).CloseIdleConnections()
	})
	return c
}

// decodeReqTestEcho unmarshals an echoHandler response body.
func decodeReqTestEcho(t *testing.T, resp *Response) reqTestEcho {
	t.Helper()
	var echo reqTestEcho
	require.NoError(t, json.Unmarshal(resp.Bytes(), &echo))
	return echo
}

// TestRequest_SetHeader_OverwritesSameKey verifies the §3.1 semantics:
// SetHeader overwrites any existing value for the key (not append) and returns
// the receiver for chaining (A1).
func TestRequest_SetHeader_OverwritesSameKey(t *testing.T) {
	r := New().R()

	ret := r.SetHeader("X-A", "1")
	require.Same(t, r, ret)

	r.SetHeader("X-A", "2")
	require.Equal(t, "2", r.header.Get("X-A"))
	require.Len(t, r.header.Values("X-A"), 1, "SetHeader MUST overwrite, not append (11-api §3.1)")

	r.SetHeader("X-B", "b")
	require.Equal(t, "b", r.header.Get("X-B"))
}

// TestRequest_SetHeaders_SetsAllPairs verifies that every map entry lands in
// the request header, overwriting same-named keys and keeping unrelated ones
// (11-api §3.1).
func TestRequest_SetHeaders_SetsAllPairs(t *testing.T) {
	r := New().R()
	r.SetHeader("X-Keep", "yes")

	ret := r.SetHeaders(map[string]string{"X-A": "1", "X-B": "2"})
	require.Same(t, r, ret)
	require.Equal(t, "1", r.header.Get("X-A"))
	require.Equal(t, "2", r.header.Get("X-B"))
	require.Equal(t, "yes", r.header.Get("X-Keep"))

	r.SetHeaders(map[string]string{"X-A": "3"})
	require.Equal(t, "3", r.header.Get("X-A"))
}

// TestRequest_AddHeader_AppendsMultiValue verifies the §3.1 append semantics:
// AddHeader preserves existing values for the key (multi-value header), in
// contrast to SetHeader which overwrites them. The first AddHeader call also
// covers the lazy-init path (12-perf §2.1).
func TestRequest_AddHeader_AppendsMultiValue(t *testing.T) {
	r := New().R()
	require.Nil(t, r.header)

	ret := r.AddHeader("X-Multi", "1")
	require.Same(t, r, ret)
	require.NotNil(t, r.header, "AddHeader MUST lazily initialize the header map")

	r.AddHeader("X-Multi", "2")
	require.Equal(t, []string{"1", "2"}, r.header.Values("X-Multi"),
		"AddHeader MUST append, preserving existing values (11-api §3.1)")

	// Contrast with SetHeader: overwriting collapses the multi-value key.
	r.SetHeader("X-Multi", "3")
	require.Equal(t, []string{"3"}, r.header.Values("X-Multi"),
		"SetHeader MUST overwrite where AddHeader appends (11-api §3.1)")
}

// TestRequest_SetQueryParam_OverwritesSameKey verifies the §3.1 overwrite
// semantics for a single query parameter.
func TestRequest_SetQueryParam_OverwritesSameKey(t *testing.T) {
	r := New().R()

	ret := r.SetQueryParam("q", "1")
	require.Same(t, r, ret)

	r.SetQueryParam("q", "2")
	require.Equal(t, "2", r.queryParams.Get("q"))
	require.Len(t, r.queryParams["q"], 1, "SetQueryParam MUST overwrite, not append (11-api §3.1)")
}

// TestRequest_SetQueryParams_SetsAllPairs verifies that every map entry lands
// in the query values, overwriting same-named keys (11-api §3.1).
func TestRequest_SetQueryParams_SetsAllPairs(t *testing.T) {
	r := New().R()
	r.SetQueryParam("keep", "yes")

	ret := r.SetQueryParams(map[string]string{"a": "1", "b": "2"})
	require.Same(t, r, ret)
	require.Equal(t, "1", r.queryParams.Get("a"))
	require.Equal(t, "2", r.queryParams.Get("b"))
	require.Equal(t, "yes", r.queryParams.Get("keep"))

	r.SetQueryParams(map[string]string{"a": "3"})
	require.Equal(t, "3", r.queryParams.Get("a"))
}

// TestRequest_AddQueryParam_AppendsMultiValue verifies the §3.1 append
// semantics for query params, mirroring AddHeader: AddQueryParam preserves
// existing values for the key while SetQueryParam overwrites them. The first
// call also covers the lazy-init path (12-perf §2.1).
func TestRequest_AddQueryParam_AppendsMultiValue(t *testing.T) {
	r := New().R()
	require.Nil(t, r.queryParams)

	ret := r.AddQueryParam("tag", "go")
	require.Same(t, r, ret)
	require.NotNil(t, r.queryParams, "AddQueryParam MUST lazily initialize the query map")

	r.AddQueryParam("tag", "resty")
	require.Equal(t, []string{"go", "resty"}, r.queryParams["tag"],
		"AddQueryParam MUST append, preserving existing values (11-api §3.1)")

	// Contrast with SetQueryParam: overwriting collapses the multi-value key.
	r.SetQueryParam("tag", "only")
	require.Equal(t, []string{"only"}, r.queryParams["tag"],
		"SetQueryParam MUST overwrite where AddQueryParam appends (11-api §3.1)")
}

// TestRequest_SetPathParam_StoresValue verifies the singular path-param
// setter stores the {name} template value (11-api §3.1); the URL substitution
// itself is asserted by T-110.
func TestRequest_SetPathParam_StoresValue(t *testing.T) {
	r := New().R()

	ret := r.SetPathParam("id", "7")
	require.Same(t, r, ret)

	r.SetPathParam("name", "bob")
	require.Equal(t, map[string]string{"id": "7", "name": "bob"}, r.pathParams)
}

// TestRequest_SetCookie_AppendsInOrder verifies that SetCookie appends one
// cookie and SetCookies appends them all, preserving call order (11-api §3.1).
func TestRequest_SetCookie_AppendsInOrder(t *testing.T) {
	r := New().R()
	c1 := &http.Cookie{Name: "a", Value: "1"}
	c2 := &http.Cookie{Name: "b", Value: "2"}
	c3 := &http.Cookie{Name: "c", Value: "3"}

	ret := r.SetCookie(c1)
	require.Same(t, r, ret)

	r.SetCookie(c2)
	r.SetCookies([]*http.Cookie{c3})
	require.Equal(t, []*http.Cookie{c1, c2, c3}, r.cookies)
}

// TestRequest_SetCookies_LazyInitFirstTouch covers the lazy-init branch of
// SetCookies (12-perf §2.1): the cookie slice MUST be created when SetCookies
// is the first cookie mutation, all given cookies MUST land in call order,
// and an empty input MUST be a no-op (11-api §3.1).
func TestRequest_SetCookies_LazyInitFirstTouch(t *testing.T) {
	r := New().R()
	require.Nil(t, r.cookies)

	c1 := &http.Cookie{Name: "a", Value: "1"}
	c2 := &http.Cookie{Name: "b", Value: "2"}
	ret := r.SetCookies([]*http.Cookie{c1, c2})
	require.Same(t, r, ret)
	require.Equal(t, []*http.Cookie{c1, c2}, r.cookies,
		"SetCookies MUST lazily initialize the slice and append all cookies in order")

	r.SetCookies(nil)
	require.Equal(t, []*http.Cookie{c1, c2}, r.cookies,
		"an empty input MUST be a no-op")
}

// TestRequest_LazyInit_UnsetMapsSlicesNil verifies the lazy-initialization
// guarantee (12-perf §2.1, M1-12 task card): header/queryParams/cookies/
// pathParams MUST stay nil until the first Set touches them, so a plain GET
// without header/query stays at zero extra allocations.
func TestRequest_LazyInit_UnsetMapsSlicesNil(t *testing.T) {
	r := New().R()
	require.Nil(t, r.header)
	require.Nil(t, r.queryParams)
	require.Nil(t, r.cookies)
	require.Nil(t, r.pathParams)

	r.SetHeader("X-A", "1")
	require.NotNil(t, r.header)
	require.Nil(t, r.queryParams, "touching one container MUST NOT initialize the others")
	require.Nil(t, r.cookies)
	require.Nil(t, r.pathParams)
}

// TestRequest_SetHeaders_LazyInitFirstTouch covers the lazy-init branch of
// SetHeaders (12-perf §2.1): the header map MUST be created when SetHeaders
// is the first header mutation, and an empty input map MUST be a safe no-op
// beyond that initialization (11-api §3.1).
func TestRequest_SetHeaders_LazyInitFirstTouch(t *testing.T) {
	r := New().R()
	require.Nil(t, r.header)

	ret := r.SetHeaders(map[string]string{"X-A": "1", "X-B": "2"})
	require.Same(t, r, ret)
	require.NotNil(t, r.header, "SetHeaders MUST lazily initialize the header map")
	require.Equal(t, "1", r.header.Get("X-A"))
	require.Equal(t, "2", r.header.Get("X-B"))

	r.SetHeaders(map[string]string{})
	require.Len(t, r.header, 2, "an empty input MUST NOT remove existing headers")
}

// TestRequest_SetQueryParams_LazyInitFirstTouch covers the lazy-init branch
// of SetQueryParams (12-perf §2.1): the query map MUST be created when
// SetQueryParams is the first query mutation, and an empty input map MUST be
// a safe no-op beyond that initialization (11-api §3.1).
func TestRequest_SetQueryParams_LazyInitFirstTouch(t *testing.T) {
	r := New().R()
	require.Nil(t, r.queryParams)

	ret := r.SetQueryParams(map[string]string{"a": "1", "b": "2"})
	require.Same(t, r, ret)
	require.NotNil(t, r.queryParams, "SetQueryParams MUST lazily initialize the query map")
	require.Equal(t, "1", r.queryParams.Get("a"))
	require.Equal(t, "2", r.queryParams.Get("b"))

	r.SetQueryParams(map[string]string{})
	require.Len(t, r.queryParams, 2, "an empty input MUST NOT remove existing params")
}

// TestRequest_SetTimeout_StoresOverride covers the request-level timeout
// setter (11-api §3.4): the duration is stored for the engine, a positive
// value overrides the Client-level requestTimeout, and 0 means "inherit the
// Client level" (contract C-03, resolved by withAttemptTimeout at execution
// time). The deadline bounds below are deliberately coarse (minutes around a
// seconds/hours target) so the assertions stay deterministic on slow CI.
func TestRequest_SetTimeout_StoresOverride(t *testing.T) {
	c := New().SetTimeout(time.Hour)
	r := c.R()
	require.Zero(t, r.requestTimeout)

	ret := r.SetTimeout(2 * time.Second)
	require.Same(t, r, ret)
	require.Equal(t, 2*time.Second, r.requestTimeout)

	// Observable part of the C-03 resolution: a positive request-level
	// override wins over the Client-level timeout.
	ctx, cancel := withAttemptTimeout(context.Background(), c, r)
	defer cancel()
	deadline, ok := ctx.Deadline()
	require.True(t, ok, "a positive resolved timeout MUST install a deadline")
	require.WithinDuration(t, time.Now().Add(2*time.Second), deadline, time.Minute,
		"the request-level override MUST win over the Client-level timeout")

	// Zero means inherit: a fresh Request without SetTimeout resolves to the
	// Client-level duration (11-api §3.4, C-03).
	r2 := c.R()
	ctx2, cancel2 := withAttemptTimeout(context.Background(), c, r2)
	defer cancel2()
	deadline2, ok2 := ctx2.Deadline()
	require.True(t, ok2)
	require.WithinDuration(t, time.Now().Add(time.Hour), deadline2, time.Minute,
		"requestTimeout==0 MUST inherit the Client-level timeout")
}

// TestRequest_SetBody_StructAutoJSON is T-103: SetBody(struct) without an
// explicit Content-Type MUST default to application/json encoding
// (14-testing §3.2 T-103, 11-api §3.2).
func TestRequest_SetBody_StructAutoJSON(t *testing.T) {
	srv := newTestServer(t, echoHandler(t))
	c := newReqTestClient(t, srv)

	resp, err := c.R().SetBody(reqTestUser{ID: 7, Name: "Alice"}).Post("/users")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	echo := decodeReqTestEcho(t, resp)
	require.Equal(t, []string{"application/json"}, echo.Headers["Content-Type"],
		"struct body without explicit Content-Type MUST default to application/json")

	var got reqTestUser
	require.NoError(t, json.Unmarshal([]byte(echo.Body), &got))
	require.Equal(t, reqTestUser{ID: 7, Name: "Alice"}, got)
}

// TestRequest_SetPathParams is T-110: {name} placeholders in the URL MUST be
// replaced by the registered path params (14-testing §3.2 T-110, 11-api §3.1).
func TestRequest_SetPathParams(t *testing.T) {
	srv := newTestServer(t, echoHandler(t))
	c := newReqTestClient(t, srv)

	resp, err := c.R().
		SetPathParams(map[string]string{"id": "1", "pid": "2"}).
		Get("/users/{id}/posts/{pid}")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	echo := decodeReqTestEcho(t, resp)
	require.Equal(t, "/users/1/posts/2", echo.URL)
}

// TestRequest_SetResult_Decodes is T-111: SetResult(&v) plus a JSON response
// MUST leave resp.Result() as the filled *v (14-testing §3.2 T-111,
// 11-api §3.2/§4.3).
func TestRequest_SetResult_Decodes(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(reqTestUser{ID: 7, Name: "Alice"})
	})
	c := newReqTestClient(t, srv)

	var v reqTestUser
	resp, err := c.R().SetResult(&v).Get("/user")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	require.Equal(t, reqTestUser{ID: 7, Name: "Alice"}, v)
	require.NotNil(t, resp.Result())
	require.Same(t, &v, resp.Result(), "Result() MUST be the pointer passed to SetResult, filled in place")
}

// TestRequest_SetError_Decodes is T-112: SetError(&e) plus a 400 JSON
// response MUST leave resp.Error() as the filled *e; without
// SetErrorOnNon2xx the error return stays nil (14-testing §3.2 T-112,
// 11-api §3.2/§4.3, execute contract C-01).
func TestRequest_SetError_Decodes(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(reqTestAPIError{Code: 42, Message: "bad request"})
	})
	c := newReqTestClient(t, srv)

	var e reqTestAPIError
	resp, err := c.R().SetError(&e).Get("/fail")
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode())

	require.Equal(t, reqTestAPIError{Code: 42, Message: "bad request"}, e)
	require.NotNil(t, resp.Error())
	require.Same(t, &e, resp.Error(), "Error() MUST be the pointer passed to SetError, filled in place")
}

// ---------------------------------------------------------------------------
// Read-only view getters (hook spec §4.2.2, P1-1)
// ---------------------------------------------------------------------------

// reqViewCtxKey is a private context key for TestRequest_View_DirectGetters.
type reqViewCtxKey struct{}

// TestRequest_View_DirectGetters covers the getters observable on a built (not
// yet dispatched) *Request: Header, QueryParams and Context (hook spec
// §4.2.2). Header/QueryParams return the live request-owned collection as a
// read-only view; when unset they read non-nil empty (mirroring
// (*Response).Header). Context returns the SetContext value, falling back to
// context.Background() when none was set.
func TestRequest_View_DirectGetters(t *testing.T) {
	c := New()

	// Header: read-only view reflects SetHeader/AddHeader.
	r := c.R().SetHeader("X-Foo", "bar").AddHeader("X-Multi", "a").AddHeader("X-Multi", "b")
	require.Equal(t, "bar", r.Header().Get("X-Foo"))
	require.Equal(t, []string{"a", "b"}, r.Header().Values("X-Multi"))

	// QueryParams: read-only view reflects SetQueryParam/AddQueryParam.
	rq := c.R().SetQueryParam("page", "2").AddQueryParam("tag", "x").AddQueryParam("tag", "y")
	require.Equal(t, "2", rq.QueryParams().Get("page"))
	require.Equal(t, []string{"x", "y"}, rq.QueryParams()["tag"])

	// Unset collections read non-nil empty (safe for lookups), and the getter
	// never mutates the request (lazy-init stays nil).
	empty := c.R()
	require.NotNil(t, empty.Header())
	require.Empty(t, empty.Header())
	require.NotNil(t, empty.QueryParams())
	require.Empty(t, empty.QueryParams())
	require.Nil(t, empty.header, "Header() getter MUST NOT lazily initialize the request map")
	require.Nil(t, empty.queryParams, "QueryParams() getter MUST NOT lazily initialize the request map")

	// Context: SetContext value is returned verbatim.
	ctx := context.WithValue(context.Background(), reqViewCtxKey{}, "v")
	rc := c.R().SetContext(ctx)
	require.Same(t, ctx, rc.Context())
	require.Equal(t, "v", rc.Context().Value(reqViewCtxKey{}))

	// Context falls back to context.Background() when unset (never nil).
	require.Equal(t, context.Background(), empty.Context())
}

// TestRequest_View_NilRequest verifies every read-only view getter is nil-safe
// (A2): a nil *Request returns the zero value of its type instead of
// panicking, matching the defensive Response getters.
func TestRequest_View_NilRequest(t *testing.T) {
	var r *Request

	require.NotNil(t, r.Context(), "nil *Request falls back to context.Background()")
	require.Equal(t, context.Background(), r.Context())
	require.Equal(t, "", r.Method())
	require.Equal(t, "", r.URL())
	require.NotNil(t, r.Header())
	require.Empty(t, r.Header())
	require.Nil(t, r.Body())
	require.NotNil(t, r.QueryParams())
	require.Empty(t, r.QueryParams())
	require.Nil(t, r.RawRequest())
	require.Equal(t, 0, r.Attempt())
}

// TestRequest_View_EngineState covers the getters whose values the engine
// stamps during dispatch — Method, URL, Body, Attempt and RawRequest — observed
// from inside HK-001 and HK-002 (hook spec §4.2.2). It pins two contract
// facts: the encode stage runs before HK-001 so Body() is already populated
// (UC-01 signature-over-body), and the wire request is NOT built until after
// HK-001 so RawRequest() reads nil there and non-nil by HK-002.
func TestRequest_View_EngineState(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newReqTestClient(t, srv)

	var (
		hk001Method  string
		hk001URL     string
		hk001Attempt int
		hk001BodyLen int
		hk001RawNil  bool
		hk002RawSet  bool
		hk002Attempt int
	)
	c.OnBeforeRequest(func(_ context.Context, req *Request) error {
		hk001Method = req.Method()
		hk001URL = req.URL()
		hk001Attempt = req.Attempt()
		hk001BodyLen = len(req.Body())
		hk001RawNil = req.RawRequest() == nil
		return nil
	})
	c.OnAfterResponse(func(_ context.Context, req *Request, _ *Response) error {
		hk002RawSet = req.RawRequest() != nil
		hk002Attempt = req.Attempt()
		return nil
	})

	resp, err := c.R().SetBody(map[string]any{"k": "v"}).Post("/engine-state")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	require.Equal(t, http.MethodPost, hk001Method, "Method() reflects the dispatched verb")
	require.Equal(t, "/engine-state", hk001URL, "URL() reflects the resty-level request URL")
	require.Equal(t, 1, hk001Attempt, "the first attempt is 1-based")
	require.Greater(t, hk001BodyLen, 0, "Body() is encoded before HK-001 fires (UC-01 signature-over-body)")
	require.True(t, hk001RawNil, "RawRequest() is nil during HK-001: the wire request is built afterward (§4.2.2)")
	require.True(t, hk002RawSet, "RawRequest() is built by the time HK-002 fires")
	require.Equal(t, 1, hk002Attempt)
}

// TestRequest_View_Attempt_PerRetry pins the per-attempt semantics of Attempt()
// (hook spec §4.2.2): it is 1-based and increments across retries, observed
// from HK-001 on each attempt (first attempt 1, first retry 2).
func TestRequest_View_Attempt_PerRetry(t *testing.T) {
	// Call 1 -> 500 (retryable); call 2 falls through to the default 200 OK.
	fs := newFaultServer(t, func(w http.ResponseWriter, _ *http.Request) bool {
		w.WriteHeader(http.StatusInternalServerError)
		return true
	})
	c := newTestClient(t, fs.Server)
	t.Cleanup(func() { http.DefaultTransport.(*http.Transport).CloseIdleConnections() })

	var attempts []int
	c.OnBeforeRequest(func(_ context.Context, req *Request) error {
		attempts = append(attempts, req.Attempt())
		return nil
	})
	c.SetRetryCount(1).AddRetryCondition(func(_ context.Context, _ *Request, resp *Response, _ error) bool {
		return resp != nil && resp.StatusCode() >= 500
	})

	resp, err := c.R().Get("/flaky")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())
	require.Equal(t, []int{1, 2}, attempts, "Attempt() is 1-based and increments per retry (§4.2.2)")
}
