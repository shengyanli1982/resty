package resty

// WrapTransport decoration-chain tests for transport.go (M2-11).
//
// Assertion SSOT: hook spec §9.1.1 T-15~T-17 (WrapTransport / HK-007
// contract, §3.1.1 interceptor semantics, §4.1.1 HK-007, §6.1.3 post-freeze
// registration exception), docs/design/10-architecture.md §4.6 (chain shape
// wrapper[0](wrapper[1](...wrapper[N](base)))), docs/design/11-api-design.md
// §2.1/§2.2 and docs/design/14-testing-strategy.md §7 (this file hosts
// T-15~T-17). Assertions are derived from the spec documents, never
// reverse-engineered from the implementation.
//
// All helpers in this file carry the m211 prefix: shared helpers such as
// hookRecorder had not landed in testutil_test.go in this snapshot (M2-09
// runs in parallel), and the prefix keeps the same-package test waves
// collision-free (C-12, task card "自有 helper 独特前缀").

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// m211 helpers (confined to the M2-11 files: transport_test.go and
// client_transport_test.go).
// ---------------------------------------------------------------------------

// m211LogEntry is one captured logr call: isError distinguishes Error from
// Info(level) so the tests can assert the exact logr verb required by the
// hook spec (e.g. T-16 "Error() 日志 MUST 记录一次").
type m211LogEntry struct {
	isError bool
	level   int
	msg     string
	err     error
}

// m211LogSink is a capturing logr.LogSink. M2 has no SetLogger yet (it lands
// in M3-04), so same-package tests assign Client.logger directly, mirroring
// the midLogSink/m210LogSink precedent of the earlier waves.
type m211LogSink struct {
	mu      sync.Mutex
	entries []m211LogEntry
}

// Init implements logr.LogSink.
func (s *m211LogSink) Init(logr.RuntimeInfo) {}

// Enabled implements logr.LogSink; every level is captured.
func (s *m211LogSink) Enabled(int) bool { return true }

// Info implements logr.LogSink.
func (s *m211LogSink) Info(level int, msg string, _ ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, m211LogEntry{level: level, msg: msg})
}

// Error implements logr.LogSink.
func (s *m211LogSink) Error(err error, msg string, _ ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, m211LogEntry{isError: true, msg: msg, err: err})
}

// WithValues implements logr.LogSink.
func (s *m211LogSink) WithValues(...any) logr.LogSink { return s }

// WithName implements logr.LogSink.
func (s *m211LogSink) WithName(string) logr.LogSink { return s }

// countErrors returns the number of captured logr Error() calls.
func (s *m211LogSink) countErrors() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, e := range s.entries {
		if e.isError {
			n++
		}
	}
	return n
}

// snapshotEntries returns a copy of the captured log entries (P2-3 tests
// inspect the V(1) nil-ignored lines through it).
func (s *m211LogSink) snapshotEntries() []m211LogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]m211LogEntry(nil), s.entries...)
}

// m211OrderRecorder records ordered decoration-chain traversal events.
type m211OrderRecorder struct {
	mu     sync.Mutex
	events []string
}

// record appends one traversal event.
func (rec *m211OrderRecorder) record(label string) {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	rec.events = append(rec.events, label)
}

// sequence returns a copy of the recorded event order.
func (rec *m211OrderRecorder) sequence() []string {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	out := make([]string, len(rec.events))
	copy(out, rec.events)
	return out
}

// m211MarkingWrapper builds a TransportWrapper that records "<name>:req"
// before delegating to the inner RoundTripper and "<name>:resp" after it
// returns, making the onion traversal order (T-15/T-165: request
// W1→W2→W3→base, response base→W3→W2→W1) observable.
func m211MarkingWrapper(rec *m211OrderRecorder, name string) TransportWrapper {
	return func(rt http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			rec.record(name + ":req")
			resp, err := rt.RoundTrip(req)
			rec.record(name + ":resp")
			return resp, err
		})
	}
}

// m211MarkerRT is a comparable-pointer http.RoundTripper test double. It
// records every RoundTrip call (optionally into an m211OrderRecorder as
// "base"), then either forwards to next (real dispatch) or answers with a
// canned 200 response carrying body.
type m211MarkerRT struct {
	rec  *m211OrderRecorder // optional: records "base" on every call
	next http.RoundTripper  // optional: forward target (real network dispatch)
	body string             // canned response body used when next == nil

	mu      sync.Mutex
	calls   int
	lastReq *http.Request
}

// RoundTrip implements http.RoundTripper.
func (m *m211MarkerRT) RoundTrip(req *http.Request) (*http.Response, error) {
	m.mu.Lock()
	m.calls++
	m.lastReq = req
	m.mu.Unlock()
	if m.rec != nil {
		m.rec.record("base")
	}
	if m.next != nil {
		return m.next.RoundTrip(req)
	}
	return m211CannedResponse(req, m.body), nil
}

// callCount returns how many requests the double has seen.
func (m *m211MarkerRT) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// lastRequest returns the most recent request seen by the double.
func (m *m211MarkerRT) lastRequest() *http.Request {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lastReq
}

// m211CannedResponse builds a minimal 200 OK *http.Response with the given
// plain-text body, following the synthetic-response pattern established by
// context_test.go and middleware_test.go.
func m211CannedResponse(req *http.Request, body string) *http.Response {
	return &http.Response{
		StatusCode:    http.StatusOK,
		Status:        "200 OK",
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{"Content-Type": []string{"text/plain; charset=utf-8"}},
		Body:          io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}
}

// m211ReleaseDefaultIdleConns closes the idle keep-alive connections pooled
// by the GLOBAL http.DefaultTransport (stdlib/fallback transports) after the
// test, so the package-wide goleak guard (leak_test.go, 14-testing §2.6) stays
// green. P2-11 note: New() clients pool on their own private clone, released
// via newTestClient's t.Cleanup(c.Close) or an explicit Close. Own-prefix twin
// of the established wave-local helper pattern (task card: goleak cleanup
// after real-network tests is mandatory).
func m211ReleaseDefaultIdleConns(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		http.DefaultTransport.(*http.Transport).CloseIdleConnections()
	})
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

// TestWrapTransport_CompositionOrder is T-15 (hook spec §9.1.1; §3.1.1
// interceptor semantics; §6.3.1; 10-arch §4.6): registering W1,W2,W3 MUST
// compose the chain so a request passes W1→W2→W3→base and the response
// travels back base→W3→W2→W1 — the first-registered wrapper is outermost.
func TestWrapTransport_CompositionOrder(t *testing.T) {
	rec := &m211OrderRecorder{}
	base := &m211MarkerRT{rec: rec, body: "ok"}

	c := New()
	c.SetTransport(base)
	c.WrapTransport(m211MarkingWrapper(rec, "W1"))
	c.WrapTransport(m211MarkingWrapper(rec, "W2"))
	c.WrapTransport(m211MarkingWrapper(rec, "W3"))

	// buildTransport is the decoration-chain unit of transport.go
	// (10-arch §4.6: wrapper[0](wrapper[1](...wrapper[N](base)))).
	rt := c.buildTransport()
	req := httptest.NewRequest(http.MethodGet, "http://resty.invalid/ping", nil)
	resp, err := rt.RoundTrip(req)
	require.NoError(t, err)
	require.NotNil(t, resp)
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t,
		[]string{"W1:req", "W2:req", "W3:req", "base", "W3:resp", "W2:resp", "W1:resp"},
		rec.sequence(),
		"request MUST pass W1→W2→W3→base and the response MUST return base→W3→W2→W1 (T-15)")
	assert.Equal(t, 1, base.callCount())
}

// TestWrapTransport_NilIgnored is T-16 (hook spec §9.1.1; §4.1.1 HK-007 nil
// handling): a wrapper returning nil MUST be ignored defensively — the chain
// MUST keep working as W1→W3→base (no panic) — and an Error() log MUST be
// recorded exactly once for the ignored wrapper.
func TestWrapTransport_NilIgnored(t *testing.T) {
	rec := &m211OrderRecorder{}
	sink := &m211LogSink{}
	base := &m211MarkerRT{rec: rec, body: "ok"}

	c := New()
	c.logger = logr.New(sink) // no SetLogger before M3-04; same-package field assignment
	c.SetTransport(base)
	c.WrapTransport(m211MarkingWrapper(rec, "W1"))
	// Contract violation on purpose: HK-007 requires a non-nil return.
	c.WrapTransport(func(_ http.RoundTripper) http.RoundTripper { return nil })
	c.WrapTransport(m211MarkingWrapper(rec, "W3"))

	rt := c.buildTransport()
	req := httptest.NewRequest(http.MethodGet, "http://resty.invalid/ping", nil)
	resp, err := rt.RoundTrip(req)
	require.NoError(t, err, "a nil-returning wrapper MUST NOT break the chain")
	require.NotNil(t, resp)
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t,
		[]string{"W1:req", "W3:req", "base", "W3:resp", "W1:resp"},
		rec.sequence(),
		"the nil wrapper MUST be skipped: chain MUST be W1→W3→base (T-16)")
	assert.Equal(t, 1, base.callCount())
	// hook spec §4.1.1 HK-007 nil 处理 / §9.1.1 T-16: the ignore event MUST
	// be logged via Error() exactly once. NOTE: the delivered implementation
	// logs this event at Info level instead (transport.go cites 13-obs §2.2
	// rule 1); the spec conflict is escalated to the Orchestrator — the
	// assertion below stays on the hook spec SSOT per the task card's
	// 断言纪律 (implementation deviations are reported, never patched around).
	assert.Equal(t, 1, sink.countErrors(),
		"hook spec T-16/§4.1.1 HK-007: the ignored nil wrapper MUST be recorded with exactly one Error() log")
}

// TestWrapTransport_AfterBuildFails is T-17 (hook spec §9.1.1; §6.1.3 HK-007
// post-freeze exception; §6.4.4; 11-api §2.1): once the transport chain is
// frozen by Build(), a WrapTransport registration MUST NOT take effect; the
// rejection MUST be recorded (deferred error channel + logr.Error) and the
// next Do() MUST return the recorded error.
func TestWrapTransport_AfterBuildFails(t *testing.T) {
	sink := &m211LogSink{}
	base := &m211MarkerRT{body: "must-not-be-reached"}
	var lateWraps atomic.Int32

	c := New()
	c.logger = logr.New(sink)
	c.SetTransport(base)
	require.NoError(t, c.Build()) // freeze the chain explicitly

	// Post-freeze registration: MUST be rejected, never appended.
	c.WrapTransport(func(rt http.RoundTripper) http.RoundTripper {
		lateWraps.Add(1)
		return rt
	})

	recorded := c.err
	require.Error(t, recorded,
		"the rejected registration MUST be recorded on the deferred configuration error channel (hook spec §6.1.3)")
	assert.Equal(t, 1, sink.countErrors(),
		"the rejection MUST be logged via logr.Error (hook spec §6.1.3)")

	// The next Do() MUST return the recorded error and MUST NOT dispatch.
	_, err := c.R().Get("http://resty.invalid/after-freeze")
	assert.ErrorIs(t, err, recorded, "Do() MUST return the recorded error (T-17)")
	assert.Equal(t, int32(0), lateWraps.Load(),
		"the rejected wrapper MUST never join the frozen chain")
	assert.Equal(t, 0, base.callCount(),
		"no request MUST be dispatched once the deferred error is recorded")
}

// TestBuildTransport_NoWrappers_ReturnsBase covers the zero-wrapper contract
// of buildTransport (M1-09 scope, 10-arch §4.6): with no registered wrapper
// the configured base MUST be returned as-is. A New() client carries its OWN
// private DefaultTransport clone as the default base (P2-11), and clearing
// the base via SetTransport(nil) restores the documented fallback to the
// global http.DefaultTransport (10-arch §4.6).
func TestBuildTransport_NoWrappers_ReturnsBase(t *testing.T) {
	base := &m211MarkerRT{body: "ok"}
	c := New()
	c.SetTransport(base)
	assert.Same(t, base, c.buildTransport(),
		"with zero wrappers buildTransport MUST return the base untouched (10-arch §4.6)")

	c2 := New() // default base: resty's own DefaultTransport clone (P2-11)
	built2, ok := c2.buildTransport().(*http.Transport)
	require.True(t, ok, "the default base MUST be an *http.Transport clone (P2-11)")
	assert.NotSame(t, http.DefaultTransport, built2,
		"P2-11: New() MUST NOT pool on the global http.DefaultTransport")
	assert.True(t, c2.ownsBaseTransport,
		"the New() clone is resty-owned, so Close sweeps it directly (P2-11)")

	c3 := New()
	c3.SetTransport(nil) // clears the base: the global fallback is restored
	assert.Same(t, http.DefaultTransport, c3.buildTransport(),
		"a nil base MUST default to http.DefaultTransport (10-arch §4.6)")
	assert.False(t, c3.ownsBaseTransport,
		"SetTransport hands base ownership back — the global is never resty-owned (P2-11)")
}

// TestRoundTripperFunc_Adapter covers the roundTripperFunc adapter of
// transport.go (M1-09 contract): it MUST implement http.RoundTripper by
// calling the wrapped function with the request and returning its results
// verbatim, mirroring net/http.HandlerFunc.
func TestRoundTripperFunc_Adapter(t *testing.T) {
	// Compile-time proof of the interface satisfaction.
	var _ http.RoundTripper = roundTripperFunc(nil)

	req := httptest.NewRequest(http.MethodGet, "http://resty.invalid/", nil)

	var gotReq *http.Request
	wantResp := m211CannedResponse(req, "adapted")
	rt := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		gotReq = r
		return wantResp, nil
	})
	resp, err := rt.RoundTrip(req)
	require.NoError(t, err)
	assert.Same(t, req, gotReq, "the adapter MUST pass the request to the wrapped func")
	assert.Same(t, wantResp, resp, "the adapter MUST return the wrapped func's response verbatim")

	wantErr := errors.New("m211 adapter boom")
	rtErr := roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, wantErr
	})
	respErr, err := rtErr.RoundTrip(req)
	assert.Nil(t, respErr)
	assert.ErrorIs(t, err, wantErr, "the adapter MUST return the wrapped func's error verbatim")
}
