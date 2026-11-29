package resty

// Tests for the Request setters and the result/error decode targets.
//
// SSOT: docs/design/14-testing-strategy.md §3.2 (T-103, T-110~T-112) and
// docs/design/11-api-design.md §3.1~§3.2. Assertions follow the spec tables
// only. Unexported fields are read directly because the unit tests live in
// package resty (14-testing §2.1) and the lazy-init guarantees are only
// observable at field level (12-perf §2.1, M1-12 task card).

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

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
// connections on http.DefaultTransport and Client.Close only arrives in M3-04.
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
