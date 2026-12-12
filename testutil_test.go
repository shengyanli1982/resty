package resty

// This file provides the shared test helpers for package resty.
//
// SSOT: docs/design/14-testing-strategy.md §4.1 (httptest servers),
// §4.2 (fault injection) and §4.4 (helpers). The signatures below are
// frozen as the contract for all downstream test tasks (M1-11 through
// M4-04, C-12).
//
// hookRecorder (14-testing §4.4) depends on the M2 Hook engine types and
// landed with M2-09 at the anchor at the bottom of this file.

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
)

// newTestServer creates a standard test server wrapping handler.
// The server is closed automatically via t.Cleanup.
func newTestServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

// newTestTLSServer creates a TLS test server wrapping handler.
// The server is closed automatically via t.Cleanup.
func newTestTLSServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewTLSServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

// echoHandler returns a handler that echoes request information
// (method, URL, headers, body) as a JSON response.
func echoHandler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"method":  r.Method,
			"url":     r.URL.String(),
			"headers": r.Header,
			"body":    string(body),
		})
	}
}

// faultFunc programs a single call of a faultServer. Returning handled=true
// means the fault has fully produced the response; returning false falls
// through to the default 200 OK.
type faultFunc func(w http.ResponseWriter, r *http.Request) (handled bool)

// faultServer is a test server with programmable per-call fault injection
// (14-testing §4.2): call n is served by faults[n] when present; any later
// call returns 200 OK.
type faultServer struct {
	*httptest.Server
	mu      sync.Mutex
	faults  []faultFunc
	callIdx int
}

// newFaultServer creates a fault-injection test server that applies the
// given faults in call order. The server is closed via t.Cleanup.
func newFaultServer(t *testing.T, faults ...faultFunc) *faultServer {
	fs := &faultServer{faults: faults}
	fs.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fs.mu.Lock()
		idx := fs.callIdx
		fs.callIdx++
		fs.mu.Unlock()
		if idx < len(fs.faults) && fs.faults[idx](w, r) {
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(fs.Close)
	return fs
}

// trackingReadCloser wraps a reader and tracks Close calls, used to assert
// that response bodies are closed exactly once on every path (T-89 subset).
type trackingReadCloser struct {
	io.Reader
	closeCount atomic.Int32
	closed     atomic.Bool
}

// Close records the call and always returns nil.
func (trc *trackingReadCloser) Close() error {
	trc.closeCount.Add(1)
	trc.closed.Store(true)
	return nil
}

// newTestClient creates a Client whose base URL points at srv.
// In-package form of the 14-testing §4.4 signature (*resty.Client -> *Client,
// resty.New() -> New()); unit tests live in package resty per §2.1.
//
// P2-11 migration: a New() client pools keep-alive connections on its OWN
// private transport clone (no longer on the global http.DefaultTransport),
// so the package-wide goleak guard needs a per-client sweep: Close is
// registered via t.Cleanup and releases exactly that client's pool. It runs
// AFTER every cleanup the test registers later (LIFO), is idempotent with an
// explicit Close inside the test body, and harmless for clients that never
// touched the network.
func newTestClient(t *testing.T, srv *httptest.Server) *Client {
	t.Helper()
	c := New().SetBaseURL(srv.URL)
	t.Cleanup(c.Close)
	return c
}

// hookRecorder records hook invocation order and arguments (14-testing
// §4.4; hook spec §9.1.1 "Hook 记录器": an internal recorder reused by the
// contract tests). A hook closure calls record when it fires; order renders
// the deterministic "HookID/Level/Index" call sequence used by the ordering
// assertions (T-01~T-03, T-59~T-67). The zero value is ready to use. The
// mutex makes concurrent-request scenarios race-free (T-26 family) even
// though the engine dispatches the hooks of one request serially on the
// caller's goroutine (hook spec §5.1.1).
type hookRecorder struct {
	mu    sync.Mutex
	calls []hookCall
}

// hookCall is one recorded hook invocation (14-testing §4.4). Attempt carries
// the HK-005 attempt argument; the frozen §4.4 record signature has no
// attempt parameter, so tests needing it append hookCall values directly
// under the recorder mutex (T-10).
type hookCall struct {
	HookID  string
	Level   string // "client" | "request"
	Index   int
	Attempt int
}

// record appends one hook invocation to the call log (14-testing §4.4).
func (hr *hookRecorder) record(hookID, level string, index int) {
	hr.mu.Lock()
	defer hr.mu.Unlock()
	hr.calls = append(hr.calls, hookCall{HookID: hookID, Level: level, Index: index})
}

// order renders the recorded calls as "HookID/Level/Index" strings in
// invocation order (14-testing §4.4).
func (hr *hookRecorder) order() []string {
	hr.mu.Lock()
	defer hr.mu.Unlock()
	result := make([]string, len(hr.calls))
	for i, c := range hr.calls {
		result[i] = fmt.Sprintf("%s/%s/%d", c.HookID, c.Level, c.Index)
	}
	return result
}
