package resty

// Client.Clone unit tests (M1-11).
//
// Assertion SSOT: 14-testing §3.2.1 T-94 and 11-api §2.1 ("Clone 深拷贝
// Client：复制全部配置与 Hook/Codec 注册切片，共享底层 *http.Client").
// M1 adaptation per Orchestrator ruling: the Hook registries arrive in M2-01,
// so deep-copy independence is pinned on the configuration and the codec
// registries.
//
// P0-1 revision (Orchestrator-ruled): T-94's "共享底层 *http.Client" is
// refined to "the clone owns a separate *http.Client that shares the
// underlying Transport pool". Sharing the *http.Client pointer let a clone's
// implicit Build re-decorate (and race) the parent's frozen chain; the clone
// now gets a shallow copy of the parent's http.Client whose Transport is reset
// to the parent's UNDECORATED base, so each client freezes its own chain while
// the connection pool (which lives on the shared *http.Transport base) is
// preserved. The assertions below pin the revised semantics.

import (
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cloneStubEncoder is a distinguishable Encoder stub: the tag makes instances
// comparable by value, so registry entries can be identity-checked without
// relying on func-value comparison. Local to this file (C-12).
type cloneStubEncoder struct{ tag string }

// Encode implements Encoder and does nothing.
func (cloneStubEncoder) Encode(w io.Writer, v any) error { return nil }

// cloneStubDecoder is the Decoder counterpart of cloneStubEncoder.
type cloneStubDecoder struct{ tag string }

// Decode implements Decoder and does nothing.
func (cloneStubDecoder) Decode(r io.Reader, v any) error { return nil }

// TestClient_Clone_IndependentHooks is T-94: Clone shares the underlying
// *http.Client (one connection pool) while configuration and codec
// registrations are deep-copied, so mutations on either side never write
// through to the other.
func TestClient_Clone_IndependentHooks(t *testing.T) {
	newConfiguredParent := func() *Client {
		return New().
			SetBaseURL("http://parent.example").
			SetName("parent").
			SetHeader("X-A", "parent").
			SetQueryParam("q", "parent").
			SetCookie(&http.Cookie{Name: "c", Value: "parent"}).
			SetErrorOnNon2xx(true).
			SetRequestBodyLimit(11).
			SetEncoder("application/xml", cloneStubEncoder{tag: "parent"}).
			SetDecoder("application/xml", cloneStubDecoder{tag: "parent"})
	}

	t.Run("own http.Client shares transport pool and copies configuration", func(t *testing.T) {
		parent := newConfiguredParent()
		clone := parent.Clone()

		// P0-1: the clone MUST own a separate *http.Client (never the parent's
		// pointer), so each client's Build freezes its own HK-007 chain without
		// writing through to the parent. The connection pool is shared via the
		// underlying undecorated base transport (T-94 revised).
		assert.NotSame(t, parent.httpClient, clone.httpClient,
			"the clone MUST own a separate *http.Client (P0-1: no shared-write race)")
		assert.Equal(t, parent.baseTransport, clone.baseTransport,
			"the undecorated base transport (connection-pool source) is shared (T-94 revised)")
		assert.Equal(t, parent.baseTransport, clone.httpClient.Transport,
			"the clone's Transport starts at the parent's UNDECORATED base, not the frozen chain (P0-1)")
		// The shallow copy carries the other http.Client fields over.
		assert.Equal(t, parent.httpClient.Timeout, clone.httpClient.Timeout)
		assert.Equal(t, parent.httpClient.Jar, clone.httpClient.Jar)

		// Configuration values and registries are copied at Clone time.
		assert.Equal(t, parent.baseURL, clone.baseURL)
		assert.Equal(t, parent.name, clone.name)
		assert.Equal(t, parent.errorOnNon2xx, clone.errorOnNon2xx)
		assert.Equal(t, parent.requestBodyLimit, clone.requestBodyLimit)
		assert.Equal(t, "parent", clone.headers.Get("X-A"))
		assert.Equal(t, "parent", clone.queryParams.Get("q"))
		require.Len(t, clone.cookies, 1)
		assert.Equal(t, "parent", clone.cookies[0].Value)
		assert.NotSame(t, parent.cookies[0], clone.cookies[0])
		assert.Equal(t, cloneStubEncoder{tag: "parent"}, clone.encoders["application/xml"])
		assert.Equal(t, cloneStubDecoder{tag: "parent"}, clone.decoders["application/xml"])
	})

	t.Run("clone mutations do not affect parent", func(t *testing.T) {
		parent := newConfiguredParent()
		clone := parent.Clone()

		clone.SetBaseURL("http://clone.example").
			SetName("clone").
			SetHeader("X-A", "clone").
			SetHeader("X-B", "clone").
			SetQueryParam("q", "clone").
			SetCookie(&http.Cookie{Name: "c", Value: "clone"}).
			SetErrorOnNon2xx(false).
			SetRequestBodyLimit(22).
			SetEncoder("application/xml", cloneStubEncoder{tag: "clone"}).
			SetDecoder("text/csv", cloneStubDecoder{tag: "clone"}).
			SetEncoder("text/csv", cloneStubEncoder{tag: "clone"})

		assert.Equal(t, "http://parent.example", parent.baseURL)
		assert.Equal(t, "parent", parent.name)
		assert.Equal(t, "parent", parent.headers.Get("X-A"))
		assert.Empty(t, parent.headers.Get("X-B"))
		assert.Equal(t, "parent", parent.queryParams.Get("q"))
		require.Len(t, parent.cookies, 1)
		assert.Equal(t, "parent", parent.cookies[0].Value)
		assert.True(t, parent.errorOnNon2xx)
		assert.Equal(t, int64(11), parent.requestBodyLimit)
		// The inherited registry entry keeps the parent-side instance and no
		// clone-side registration leaked into the parent maps.
		assert.Equal(t, cloneStubEncoder{tag: "parent"}, parent.encoders["application/xml"])
		assert.NotContains(t, parent.encoders, "text/csv")
		assert.NotContains(t, parent.decoders, "text/csv")
	})

	t.Run("parent mutations do not affect clone", func(t *testing.T) {
		parent := newConfiguredParent()
		clone := parent.Clone()

		parent.SetBaseURL("http://parent2.example").
			SetHeader("X-A", "parent2").
			SetQueryParam("q", "parent2").
			SetEncoder("application/json", cloneStubEncoder{tag: "parent2"}).
			SetDecoder("application/json", cloneStubDecoder{tag: "parent2"})
		parent.cookies[0].Value = "mutated"

		assert.Equal(t, "http://parent.example", clone.baseURL)
		assert.Equal(t, "parent", clone.headers.Get("X-A"))
		assert.Equal(t, "parent", clone.queryParams.Get("q"))
		assert.Equal(t, "parent", clone.cookies[0].Value)
		assert.Equal(t, cloneStubEncoder{tag: "parent"}, clone.encoders["application/xml"])
		// The clone keeps its own copy of the inherited built-in JSON codec.
		assert.Equal(t, jsonEncoder{}, clone.encoders["application/json"])
		assert.Equal(t, jsonDecoder{}, clone.decoders["application/json"])
	})
}

// cloneCountingWrapper returns a TransportWrapper whose RoundTripper bumps
// counter on every request pass-through, then delegates to the wrapped base.
// Local to this file (C-12). It is the probe used by the P0-1 regressions to
// count how many times a client's frozen chain is traversed per request.
func cloneCountingWrapper(counter *atomic.Int32) TransportWrapper {
	return func(rt http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			counter.Add(1)
			return rt.RoundTrip(req)
		})
	}
}

// TestClient_Clone_NoDoubleWrapAfterParentBuild is the P0-1 regression (L5
// code-quality report P0-1; hook spec §6.4.4 "derive a new Client via Clone
// and register there"): cloning an ALREADY-BUILT parent and issuing requests
// on both MUST NOT double-wrap the shared transport chain, MUST NOT rewrite
// the parent's frozen chain, and MUST keep the parent/clone chains isolated.
//
// The report's computed evidence for the buggy shared-*http.Client design was
// a cumulative wrapper counter of 1 → 3 → 5 (parent req1 → clone req1 →
// parent req2, each round after the clone's Build adding TWO passes). With the
// fix (own *http.Client + undecorated baseTransport) each request passes its
// OWN chain exactly once, so the same sequence reads 1 → 2 → 3, and a
// clone-only wrapper never fires on a parent request.
func TestClient_Clone_NoDoubleWrapAfterParentBuild(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	base := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(base.CloseIdleConnections)

	var shared atomic.Int32 // counts the parent's wrapper, which the clone copies
	parent := New().SetBaseURL(srv.URL).SetTransport(base)
	parent.WrapTransport(cloneCountingWrapper(&shared))

	// Parent's first request freezes the parent's chain W(base).
	resp, err := parent.R().Get("/p1")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	require.Equal(t, int32(1), shared.Load(),
		"parent req1 passes its wrapper exactly once (P0-1 baseline; report showed 1)")

	// Clone AFTER the parent was built. The clone copies the wrapper list and
	// inherits the UNDECORATED base, so its own implicit Build wraps base once.
	clone := parent.Clone()

	var cloneOnly atomic.Int32
	clone.WrapTransport(cloneCountingWrapper(&cloneOnly))

	resp2, err := clone.R().Get("/c1")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp2.StatusCode())
	assert.Equal(t, int32(2), shared.Load(),
		"clone req1 adds exactly ONE pass of the copied wrapper (report bug: +2 → cumulative 3)")
	assert.Equal(t, int32(1), cloneOnly.Load(),
		"the clone-only wrapper fired once on the clone's request")

	// Parent's SECOND request: its frozen chain must be untouched by the clone's Build.
	resp3, err := parent.R().Get("/p2")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp3.StatusCode())
	assert.Equal(t, int32(3), shared.Load(),
		"parent req2 still adds exactly ONE pass — the clone's Build did NOT rewrite the parent's chain (report bug: +2 → cumulative 5)")
	assert.Equal(t, int32(1), cloneOnly.Load(),
		"the clone-only wrapper NEVER fires on a parent request — parent chain is isolated (report consequence #2)")
}

// TestClient_Clone_ConcurrentParentAndClone_NoRace is the P0-1 data-race
// regression (report consequence #3): the old design wrote the SHARED
// httpClient.Transport during the clone's implicit Build while concurrent
// parent requests read it via http.Client.Do — a race under the Go memory
// model. With own *http.Client values there is no shared mutable Transport, so
// concurrent parent + clone traffic stays clean under `go test -race`. The
// copied wrapper fires once per request across both clients (no double-wrap,
// no lost writes).
func TestClient_Clone_ConcurrentParentAndClone_NoRace(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	base := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(base.CloseIdleConnections)

	parent := New().SetBaseURL(srv.URL).SetTransport(base)
	var wrapperCalls atomic.Int32
	parent.WrapTransport(cloneCountingWrapper(&wrapperCalls))
	require.NoError(t, parent.Build()) // freeze the parent chain up front

	// Clone with a fresh buildOnce: the first clone request triggers the
	// clone's implicit Build, which under the old design raced the parent's
	// in-flight reads of the shared httpClient.Transport.
	clone := parent.Clone()

	const iterations = 40
	const maxInFlight = 16 // Windows listener-backlog hardening, mirrors T-85
	sem := make(chan struct{}, maxInFlight)
	var wg sync.WaitGroup
	for range iterations {
		wg.Add(2)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			_, _ = parent.R().Get("/p")
		}()
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			_, _ = clone.R().Get("/c")
		}()
	}
	wg.Wait()

	// The copied wrapper fires once per request on both clients: iterations
	// parent requests + iterations clone requests, each traversing its OWN
	// frozen chain exactly once.
	assert.Equal(t, int32(2*iterations), wrapperCalls.Load(),
		"every request passes the (copied) wrapper exactly once — no double-wrap, no lost writes (P0-1)")
}

// TestClient_Clone_DoesNotInheritBaseOwnership is the P2-11 Clone pin: the
// clone SHARES the parent's private base transport (one pool, T-94 refined),
// but base OWNERSHIP stays with the parent — only the parent's Close sweeps
// the pool directly, so a clone's Close can never double-claim the shared
// base (no double CloseIdleConnections semantics on the parent's transport).
func TestClient_Clone_DoesNotInheritBaseOwnership(t *testing.T) {
	parent := New()
	require.True(t, parent.ownsBaseTransport, "New() owns its private clone (P2-11)")

	clone := parent.Clone()
	assert.False(t, clone.ownsBaseTransport,
		"ownership is NOT inherited — the parent created the base (P2-11)")
	assert.Equal(t, parent.baseTransport, clone.baseTransport,
		"parent and clone share the SAME pool through the shared base (T-94)")
	assert.Same(t, clone.baseTransport, clone.httpClient.Transport,
		"the clone's own httpClient starts from the shared undecorated base (P0-1)")
}
