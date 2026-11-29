package resty

// Request-level hook registration API tests (M2-10).
//
// Assertion SSOT: hook spec §6.1.1 (Request registration rows: append-only,
// nil ignored with a V(1) log, receiver returned for chaining, effective for
// that request only), §6.1.3 (a *Request is built by a single goroutine,
// registries lazily initialized — 12-perf §2.1), §6.3.2 (HK-001 merge order:
// Client-level segment first, then Request-level), decision D-24 (the
// Request-level HK-004 AddRetryCondition is effective) and
// docs/design/11-api-design.md §3.5/§3.6 — including the documented absence
// of a Request-level HK-006 OnPanic. Engine dispatch internals (reverse
// post-hook order, short-circuit, panic recovery) belong to the M2-09 wave.
//
// The m210-prefixed helpers (recorder, log sink, idle-conn release) live in
// client_hook_test.go; see the note there about the parallel hookRecorder
// delivery in testutil_test.go.

import (
	"context"
	"net/http"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// m210TotalReqHooks returns the total number of hooks registered across all
// seven Request-level registries, used to assert lazy initialization and the
// per-registry isolation of a registration.
func m210TotalReqHooks(r *Request) int {
	return len(r.reqOnBeforeRequest) + len(r.reqOnRequestBuilt) +
		len(r.reqOnAfterResponse) + len(r.reqOnError) +
		len(r.reqRetryConditions) + len(r.reqOnRetry) + len(r.reqOnAfterDecode)
}

// TestRequestHookRegistration_LazyInit asserts the Request-level
// registration semantics of hook spec §6.1.1/§6.1.3 and 12-perf §2.1: every
// registry slice is nil until the first registration initializes it, each
// registration method returns the receiver for chaining, and a nil hook is
// ignored (leaving the slice nil) with a V(1) log line.
func TestRequestHookRegistration_LazyInit(t *testing.T) {
	tests := []struct {
		name        string
		registerOne func(r *Request) *Request
		registerNil func(r *Request) *Request
		sliceLen    func(r *Request) int
	}{
		{
			name: "OnBeforeRequest",
			registerOne: func(r *Request) *Request {
				return r.OnBeforeRequest(func(context.Context, *Request) error { return nil })
			},
			registerNil: func(r *Request) *Request { return r.OnBeforeRequest(nil) },
			sliceLen:    func(r *Request) int { return len(r.reqOnBeforeRequest) },
		},
		{
			name: "OnRequestBuilt",
			registerOne: func(r *Request) *Request {
				return r.OnRequestBuilt(func(context.Context, *http.Request) error { return nil })
			},
			registerNil: func(r *Request) *Request { return r.OnRequestBuilt(nil) },
			sliceLen:    func(r *Request) int { return len(r.reqOnRequestBuilt) },
		},
		{
			name: "OnAfterResponse",
			registerOne: func(r *Request) *Request {
				return r.OnAfterResponse(func(context.Context, *Request, *Response) error { return nil })
			},
			registerNil: func(r *Request) *Request { return r.OnAfterResponse(nil) },
			sliceLen:    func(r *Request) int { return len(r.reqOnAfterResponse) },
		},
		{
			name:        "OnError",
			registerOne: func(r *Request) *Request { return r.OnError(func(context.Context, *Request, *Response, error) {}) },
			registerNil: func(r *Request) *Request { return r.OnError(nil) },
			sliceLen:    func(r *Request) int { return len(r.reqOnError) },
		},
		{
			name: "AddRetryCondition",
			registerOne: func(r *Request) *Request {
				return r.AddRetryCondition(func(context.Context, *Request, *Response, error) bool { return false })
			},
			registerNil: func(r *Request) *Request { return r.AddRetryCondition(nil) },
			sliceLen:    func(r *Request) int { return len(r.reqRetryConditions) },
		},
		{
			name:        "OnRetry",
			registerOne: func(r *Request) *Request { return r.OnRetry(func(context.Context, *Request, *Response, error, int) {}) },
			registerNil: func(r *Request) *Request { return r.OnRetry(nil) },
			sliceLen:    func(r *Request) int { return len(r.reqOnRetry) },
		},
		{
			name: "OnAfterDecode",
			registerOne: func(r *Request) *Request {
				return r.OnAfterDecode(func(context.Context, *Request, *Response, any, error) {})
			},
			registerNil: func(r *Request) *Request { return r.OnAfterDecode(nil) },
			sliceLen:    func(r *Request) int { return len(r.reqOnAfterDecode) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := &m210LogSink{}
			c := New()
			c.logger = logr.New(sink)

			// Lazy initialization: an unregistered Request keeps every
			// registry slice nil (12-perf §2.1).
			r := c.R()
			assert.Nil(t, r.reqOnBeforeRequest)
			assert.Nil(t, r.reqOnRequestBuilt)
			assert.Nil(t, r.reqOnAfterResponse)
			assert.Nil(t, r.reqOnError)
			assert.Nil(t, r.reqRetryConditions)
			assert.Nil(t, r.reqOnRetry)
			assert.Nil(t, r.reqOnAfterDecode)

			// The first registration initializes exactly its own slice and
			// returns the receiver (§6.1.1).
			ret := tt.registerOne(r)
			assert.Same(t, r, ret, "registration methods MUST return the receiver for chaining")
			assert.Equal(t, 1, tt.sliceLen(r), "the first registration MUST make the slice non-nil")
			assert.Equal(t, 1, m210TotalReqHooks(r), "only the registered registry is initialized")

			// A nil hook is ignored: the slice stays nil, one V(1) log line
			// is emitted and the call never panics (§6.1.1).
			r2 := c.R()
			var nilRet *Request
			require.NotPanics(t, func() { nilRet = tt.registerNil(r2) })
			assert.Same(t, r2, nilRet)
			assert.Zero(t, tt.sliceLen(r2), "an ignored nil hook MUST NOT initialize the slice")
			assert.Zero(t, m210TotalReqHooks(r2))
			assert.Equal(t, 1, sink.countInfoAtLevel(1),
				"exactly one V(1) log line MUST report the ignored nil hook (§6.1.1)")
		})
	}
}

// TestRequestHook_RunsAfterClientHooks asserts the merge order of hook spec
// §6.3.2 for the forward pre-hooks: Client-level HK-001 registrations run
// first in registration order, then the Request-level ones (C1, C2, R1, R2)
// — and Request-level hooks are effective for that single request only
// (§6.1.1, 11-api §3.6).
func TestRequestHook_RunsAfterClientHooks(t *testing.T) {
	rec := &m210Recorder{}
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	m210ReleaseIdleConns(t)

	c.OnBeforeRequest(func(context.Context, *Request) error { rec.record("C1"); return nil }).
		OnBeforeRequest(func(context.Context, *Request) error { rec.record("C2"); return nil })

	req := c.R().
		OnBeforeRequest(func(context.Context, *Request) error { rec.record("R1"); return nil }).
		OnBeforeRequest(func(context.Context, *Request) error { rec.record("R2"); return nil })

	resp, err := req.Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode())

	assert.Equal(t, []string{"C1", "C2", "R1", "R2"}, rec.sequence(),
		"HK-001 merge order: [Client-level ...] ++ [Request-level ...] (§6.3.2)")

	// Request-level registrations are scoped to that request: a second
	// request from the same client runs only the Client-level hooks.
	rec.reset()
	_, err = c.R().Get("/")
	require.NoError(t, err)
	assert.Equal(t, []string{"C1", "C2"}, rec.sequence(),
		"Request-level hooks MUST be effective for that request only (§6.1.1)")
}

// TestRequestHook_NoRequestLevelOnPanic is the documentary assertion for
// 11-api §3.6 / hook spec §6.3.2 (HK-006 "仅 Client 级") and appendix B.6:
// panic observation is deliberately Client-level only — the *Request
// registration surface has no OnPanic method (the compile-time absence is
// pinned here via reflection), while the *Client surface provides it.
func TestRequestHook_NoRequestLevelOnPanic(t *testing.T) {
	requestType := reflect.TypeOf(&Request{})
	_, requestHasOnPanic := requestType.MethodByName("OnPanic")
	assert.False(t, requestHasOnPanic,
		"HK-006 has no Request-level registration: panics are observed uniformly at the Client level (11-api §3.6)")

	clientType := reflect.TypeOf(&Client{})
	_, clientHasOnPanic := clientType.MethodByName("OnPanic")
	assert.True(t, clientHasOnPanic,
		"HK-006 OnPanic is registered at the Client level (11-api §2.3)")
}

// TestRequestHook_AddRetryCondition asserts decision D-24 (hook spec §6.1.1
// Request row AddRetryCondition, appendix C, 11-api §3.5): a Request-level
// HK-004 condition is effective — it alone drives the retry decision for
// that request, OR-combined with (here absent) Client-level conditions
// (§6.3.2), and it is scoped to that single request.
func TestRequestHook_AddRetryCondition(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	// No Client-level retry count and no Client-level condition: the retry
	// decision can only come from the Request-level condition (D-24).
	c := newTestClient(t, srv).
		SetRetryWaitTime(time.Millisecond).
		SetRetryMaxWaitTime(2 * time.Millisecond)
	m210ReleaseIdleConns(t)

	var condCalls atomic.Int32
	cond := func(_ context.Context, _ *Request, resp *Response, _ error) bool {
		condCalls.Add(1)
		return resp != nil && resp.StatusCode() == http.StatusInternalServerError
	}

	req := c.R().SetRetryCount(2)
	assert.Same(t, req, req.AddRetryCondition(cond), "AddRetryCondition returns the receiver (§6.1.1)")

	resp, err := req.Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode(),
		"the request-level condition MUST have driven the retry to the 200 attempt")
	assert.Equal(t, int32(2), hits.Load(), "exactly one retry: attempt 1 (500) + attempt 2 (200)")
	assert.Positive(t, condCalls.Load(), "the request-level condition MUST be evaluated (D-24)")

	// Scoped to that request: a follow-up request from the same client
	// performs a single attempt and the previous request's condition is
	// never evaluated again (§6.1.1: Request-level registration is
	// effective for that request only).
	condCalls.Store(0)
	resp2, err2 := c.R().Get("/")
	require.NoError(t, err2)
	require.NotNil(t, resp2)
	assert.Equal(t, int32(3), hits.Load(), "a request without the condition performs a single attempt")
	assert.Zero(t, condCalls.Load(), "the previous request's condition MUST NOT leak into a new request")
}
