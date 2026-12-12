package resty

// Execution entry-point tests for Request.
//
// SSOT: docs/design/11-api-design.md §3.7 (Execute/Send and the seven
// per-method shorthands) and §2.6 (the Client shorthands are internally
// equivalent to c.R().<Method>(url)); 14-testing §7 assigns this file to the
// Request.Execute entries without dedicated T-xx rows. Assertions check the
// wire-observable behavior: method passing, URL passing and equivalence.

import (
	"net/http"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestRequest_Execute_PassesMethodAndURL verifies the §3.7 entry semantics:
// Execute(method, url) dispatches the given method and a relative url is
// resolved against the client base URL.
func TestRequest_Execute_PassesMethodAndURL(t *testing.T) {
	srv := newTestServer(t, echoHandler(t))
	c := newReqTestClient(t, srv)

	resp, err := c.R().Execute(http.MethodPost, "/exec")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	echo := decodeReqTestEcho(t, resp)
	require.Equal(t, http.MethodPost, echo.Method)
	require.Equal(t, "/exec", echo.URL)
}

// TestRequest_Send_PassesMethodAndURL verifies that Send is an alias of
// Execute with identical behavior (11-api §3.7).
func TestRequest_Send_PassesMethodAndURL(t *testing.T) {
	srv := newTestServer(t, echoHandler(t))
	c := newReqTestClient(t, srv)

	resp, err := c.R().Send(http.MethodPut, "/send")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	echo := decodeReqTestEcho(t, resp)
	require.Equal(t, http.MethodPut, echo.Method)
	require.Equal(t, "/send", echo.URL)
}

// TestRequest_ConvenienceMethods_PassFixedMethod verifies that each of the
// seven shorthands dispatches its fixed HTTP method with the given url
// (11-api §3.7). The recorder handler keeps the assertions body-free so HEAD
// (which suppresses the response body) behaves like every other method.
func TestRequest_ConvenienceMethods_PassFixedMethod(t *testing.T) {
	var mu sync.Mutex
	var recorded []string

	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		recorded = append(recorded, r.Method+" "+r.URL.Path)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	c := newReqTestClient(t, srv)

	shorthands := []struct {
		name string
		call func(*Request, string) (*Response, error)
	}{
		{"Get", (*Request).Get},
		{"Post", (*Request).Post},
		{"Put", (*Request).Put},
		{"Patch", (*Request).Patch},
		{"Delete", (*Request).Delete},
		{"Head", (*Request).Head},
		{"Options", (*Request).Options},
	}
	for _, sh := range shorthands {
		t.Run(sh.name, func(t *testing.T) {
			resp, err := sh.call(c.R(), "/conv")
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode())
		})
	}

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{
		"GET /conv", "POST /conv", "PUT /conv", "PATCH /conv",
		"DELETE /conv", "HEAD /conv", "OPTIONS /conv",
	}, recorded)
}

// TestRequest_Execute_EquivalentToClientConvenience verifies 11-api §2.6:
// the Client shorthands are internally equivalent to c.R().<Method>(url) —
// both forms MUST produce identical wire requests and identical outcomes.
func TestRequest_Execute_EquivalentToClientConvenience(t *testing.T) {
	var mu sync.Mutex
	var recorded []string

	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		recorded = append(recorded, r.Method+" "+r.URL.Path)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	c := newReqTestClient(t, srv)

	clientGet, err := c.Get("/eq")
	require.NoError(t, err)
	requestGet, err := c.R().Get("/eq")
	require.NoError(t, err)
	require.Equal(t, clientGet.StatusCode(), requestGet.StatusCode())
	require.True(t, requestGet.IsSuccess())

	clientPost, err := c.Post("/eq")
	require.NoError(t, err)
	requestPost, err := c.R().Post("/eq")
	require.NoError(t, err)
	require.Equal(t, clientPost.StatusCode(), requestPost.StatusCode())
	require.True(t, requestPost.IsSuccess())

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"GET /eq", "GET /eq", "POST /eq", "POST /eq"}, recorded,
		"client shorthand and R().<Method> MUST hit the wire identically")
}
