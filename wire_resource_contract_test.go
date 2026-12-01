package resty

// Wire / codec / resource-safety contract tests (M2-16, sibling of
// hook_contract_test.go).
//
// Assertion SSOT: hook spec §9.1 contract table (the T-36~T-53 gap rows not
// covered by M2-09~M2-14) plus the normative clauses they cite: §3.2.4
// (HK-010 mutable-field matrix), §4.1.1 (HK-008/HK-010 contracts), §4.3.5
// (*CodecError), §5.4 (resource safety: single defer invariant, drain and
// close, ctx-cancel immediate close), §6.3.5 (codec lookup and Content-Type
// normalization), §5.3.2 (sync.Pool policy, CVE-2023-45286) and §7.1 (SSRF
// host re-check); docs/design/14-testing-strategy.md §4 (shared helpers:
// hookRecorder, faultServer, trackingReadCloser — testutil_test.go).
//
// Coverage map (this file): T-36, T-37, T-38, T-39, T-44, T-46, T-47, T-48,
// T-49, T-50, T-52, T-53. The hook-lifecycle rows (T-20~T-32, T-42, T-43,
// T-57, T-58) live in the sibling hook_contract_test.go.
//
// Orchestrator ruling registry (M2-16 task card):
//   - D-30: T-41 satisfied by T-139/T-145 (encode-once + byte-identical
//     replay) — deliberately NOT re-implemented here; the spec row's
//     "encoder called twice" wording is stale.
//   - T-40 duplicates T-128 (encoder panic → HK-006 + *CodecError{Panicked:
//     true}), covered by error_codec_test.go — mapping registered, not
//     re-implemented.
//   - D-28: T-54/T-55/T-56 (metrics/prom) were deferred to M3 (since
//     landed: metrics.go, restycontrib/restyprom) — not implemented in
//     this wave.
//   - T-38: both halves are asserted here — the behavior half (custom
//     encoder overrides the built-in) and the V(2) override-log half (the
//     log wiring landed in M4-06; the former M3-05 anchor is consumed).
//   - D-26: the spec's resp.DecodeSkipped / resp.Truncated fields are
//     realized as the methods DecodeSkipped()/Truncated().
//   - attempt is 1-based everywhere (appendix F Q2).

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wrcReleaseIdleConns sweeps the GLOBAL http.DefaultTransport idle pool
// (stdlib/fallback transports) so the package-level goleak guard
// (leak_test.go TestMain) sees no leftover net/http goroutines (task card:
// idle cleanup with the file's own helper prefix). P2-11 note: New() clients
// pool on their own private clone, released via newTestClient's
// t.Cleanup(c.Close) or an explicit Close in the test body.
func wrcReleaseIdleConns() {
	http.DefaultTransport.(*http.Transport).CloseIdleConnections()
}

// wrcProbeEncoder is a recording HK-008 encoder (codec.go Encoder): it
// counts calls and writes a fixed payload, making codec routing observable
// on the wire (T-36/T-37/T-38).
type wrcProbeEncoder struct {
	calls atomic.Int32
	out   string
}

// Encode implements Encoder: count the call and write the fixed payload.
func (e *wrcProbeEncoder) Encode(w io.Writer, _ any) error {
	e.calls.Add(1)
	_, err := io.WriteString(w, e.out)
	return err
}

// wrcOverrideLogEntry is one Info call recorded by wrcOverrideLogSink.
type wrcOverrideLogEntry struct {
	level int
	msg   string
	kvs   []any
}

// kvValue returns the value paired with key in the entry's kv sequence.
func (e wrcOverrideLogEntry) kvValue(key string) (any, bool) {
	for i := 0; i+1 < len(e.kvs); i += 2 {
		if k, ok := e.kvs[i].(string); ok && k == key {
			return e.kvs[i+1], true
		}
	}
	return nil, false
}

// wrcOverrideLogSink is a recording logr.LogSink for the T-38 V(2)
// override-log assertion, rebuilt under this file's wrc* prefix (task rule:
// no cross-file borrowing of private helpers — same minimal shape as
// request_debug_test.go dbgLogSink). Every level passes the Enabled gate so
// V(2)-guarded lines actually fire; the mutex follows the dbgLogSink
// convention even though the override line is emitted synchronously on the
// test goroutine.
type wrcOverrideLogSink struct {
	mu      sync.Mutex
	entries []wrcOverrideLogEntry
}

// Init implements logr.LogSink.
func (s *wrcOverrideLogSink) Init(logr.RuntimeInfo) {}

// Enabled implements logr.LogSink; every level is enabled so V(2) traces
// are emitted and recorded.
func (s *wrcOverrideLogSink) Enabled(int) bool { return true }

// Info implements logr.LogSink and records the call verbatim.
func (s *wrcOverrideLogSink) Info(level int, msg string, kv ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, wrcOverrideLogEntry{
		level: level,
		msg:   msg,
		kvs:   append([]any(nil), kv...),
	})
}

// Error implements logr.LogSink; the same-key override path MUST NOT log at
// Error (13-obs §2.2: Error is reserved for unrecoverable failures), so
// error lines are intentionally not recorded.
func (s *wrcOverrideLogSink) Error(error, string, ...any) {}

// WithValues implements logr.LogSink; the recording sink stays the single
// collection point.
func (s *wrcOverrideLogSink) WithValues(...any) logr.LogSink { return s }

// WithName implements logr.LogSink.
func (s *wrcOverrideLogSink) WithName(string) logr.LogSink { return s }

// find returns the recorded Info calls emitted at the given level with the
// exact literal message.
func (s *wrcOverrideLogSink) find(level int, msg string) []wrcOverrideLogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []wrcOverrideLogEntry
	for _, e := range s.entries {
		if e.level == level && e.msg == msg {
			out = append(out, e)
		}
	}
	return out
}

// wrcFault500 programs one 500 response on a faultServer (14-testing §4.2).
func wrcFault500(w http.ResponseWriter, _ *http.Request) bool {
	w.WriteHeader(http.StatusInternalServerError)
	return true
}

// wrcRetryOn5xx is an HK-004 predicate retrying 5xx responses (pure
// decision, hook spec §4.1.1 HK-004).
func wrcRetryOn5xx(_ context.Context, _ *Request, resp *Response, _ error) bool {
	return resp != nil && resp.StatusCode() >= 500
}

// wrcRemoteLog records the server-observed RemoteAddr of every hit, used to
// prove keep-alive connection reuse (the response body was drained and
// closed) in T-48.
type wrcRemoteLog struct {
	mu      sync.Mutex
	remotes []string
}

func (l *wrcRemoteLog) add(remote string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.remotes = append(l.remotes, remote)
}

func (l *wrcRemoteLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.remotes...)
}

// wrcConnCounter tracks the number of currently open server-side TCP
// connections through http.Server.ConnState (hook spec §9.1.1: resource
// safety tests assert connection counts via httptest.Server).
type wrcConnCounter struct {
	open atomic.Int32
}

// wrcNewConnCountingServer starts an httptest server whose ConnState hook
// counts open connections: StateNew increments, StateClosed decrements. The
// server is closed via t.Cleanup.
func wrcNewConnCountingServer(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *wrcConnCounter) {
	t.Helper()
	ctr := &wrcConnCounter{}
	srv := httptest.NewUnstartedServer(handler)
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			ctr.open.Add(1)
		case http.StateClosed:
			ctr.open.Add(-1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv, ctr
}

// wrcWaitConnsOpen polls the connection counter until it reaches want
// (ConnState transitions fire on server goroutines, slightly after the
// client-side close) and fails the test after 3s.
func wrcWaitConnsOpen(t *testing.T, ctr *wrcConnCounter, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if int(ctr.open.Load()) == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("server-side open connection count did not reach %d within 3s (open=%d)",
		want, ctr.open.Load())
}

// wrcFindSyncPool walks the resty-owned struct closure of t and returns the
// field path of the first sync.Pool found ("" when there is none). Only
// types from the resty package are descended into; stdlib/third-party struct
// internals (e.g. http.Client) are out of scope for the §5.3.2 MUST NOT —
// the policy forbids the library itself from pooling *Request/*Response.
func wrcFindSyncPool(t reflect.Type, path string, seen map[reflect.Type]bool, depth int) string {
	poolType := reflect.TypeOf(sync.Pool{})
	if t == poolType {
		return path
	}
	if depth > 8 {
		return "" // bounded walk: the resty type graph is shallow
	}
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Chan:
		return wrcFindSyncPool(t.Elem(), path+"[]", seen, depth+1)
	case reflect.Map:
		if p := wrcFindSyncPool(t.Key(), path+"[key]", seen, depth+1); p != "" {
			return p
		}
		return wrcFindSyncPool(t.Elem(), path+"[val]", seen, depth+1)
	case reflect.Struct:
		if t.PkgPath() != reflect.TypeOf(Client{}).PkgPath() {
			return "" // only resty-owned types are in scope
		}
		if seen[t] {
			return ""
		}
		seen[t] = true
		for i := range t.NumField() {
			f := t.Field(i)
			if p := wrcFindSyncPool(f.Type, path+"."+f.Name, seen, depth+1); p != "" {
				return p
			}
		}
	}
	return ""
}

// TestEncoder_ContentTypeLookup is T-36 (hook spec §9.1, §6.3.5, §4.1.1
// HK-008): an encoder registered for application/x-protobuf MUST be hit when
// the request declares that Content-Type, and the built-in JSON encoder MUST
// NOT be called — codec dispatch is a keyed single choice, never a fallback
// chain. The JSON slot carries a counting sentinel (the registry is a map:
// registering a probe there is the only way to observe a would-be JSON
// fallback from the public API); with correct routing it is never invoked.
func TestEncoder_ContentTypeLookup(t *testing.T) {
	var mu sync.Mutex
	var wireBody []byte
	var wireCT string
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		wireBody = b
		wireCT = r.Header.Get("Content-Type")
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})

	proto := &wrcProbeEncoder{out: "PROTO:<t36>"}
	jsonSentinel := &wrcProbeEncoder{out: `{"slot":"json"}`}
	c := newTestClient(t, srv)
	c.SetEncoder("application/x-protobuf", proto)
	c.SetEncoder("application/json", jsonSentinel) // observation sentinel, see GoDoc
	t.Cleanup(wrcReleaseIdleConns)

	resp, err := c.R().
		SetHeader("Content-Type", "application/x-protobuf").
		SetBody(map[string]string{"k": "v"}). // a non-bytes body routes through HK-008
		Post("/")
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.Equal(t, int32(1), proto.calls.Load(),
		"§6.3.5: the registered x-protobuf encoder MUST be hit (O(1) keyed lookup)")
	assert.Equal(t, int32(0), jsonSentinel.calls.Load(),
		"§4.1.1 HK-008: keyed single choice — the built-in JSON encoder MUST NOT be called")

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, "PROTO:<t36>", string(wireBody),
		"the wire body MUST be the hit encoder's output")
	assert.Equal(t, "application/x-protobuf", wireCT,
		"the explicit request Content-Type is the lookup key and stays on the wire")
}

// TestEncoder_ParamStripping is T-37 (hook spec §9.1, §6.3.5 tiered-fallback
// rule 2): a request Content-Type of "application/json; charset=utf-8" MUST
// hit the "application/json" registration — parameters are stripped by the
// mime.ParseMediaType normalization. This is the encoder-side counterpart of
// the decoder-side T-122.
func TestEncoder_ParamStripping(t *testing.T) {
	var mu sync.Mutex
	var wireBody []byte
	var wireCT string
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		wireBody = b
		wireCT = r.Header.Get("Content-Type")
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})

	probe := &wrcProbeEncoder{out: `{"enc":"custom-json"}`}
	c := newTestClient(t, srv)
	c.SetEncoder("application/json", probe) // canonical key, no parameters
	t.Cleanup(wrcReleaseIdleConns)

	_, err := c.R().
		SetHeader("Content-Type", "application/json; charset=utf-8").
		SetBody(map[string]string{"k": "v"}).
		Post("/")
	require.NoError(t, err)

	assert.Equal(t, int32(1), probe.calls.Load(),
		"§6.3.5 rule 2: parameter stripping MUST route 'application/json; charset=utf-8' to 'application/json'")

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, `{"enc":"custom-json"}`, string(wireBody),
		"the stripped-key encoder produced the wire body")
	assert.Equal(t, "application/json; charset=utf-8", wireCT,
		"the explicit Content-Type (with parameters) is preserved verbatim on the wire")
}

// TestEncoder_OverrideBuiltin is T-38 (hook spec §9.1, §3.1.1, §6.3.5):
// SetEncoder("application/json", custom) overrides the built-in JSON encoder
// (last registration wins on the same key) and — the log half of T-38,
// wired in M4-06 — the override emits exactly one V(2) trace line carrying
// the §2.3 whitelist fields content_type and hook_id (13-obs §2.2 V(2) row).
func TestEncoder_OverrideBuiltin(t *testing.T) {
	var mu sync.Mutex
	var wireBody []byte
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		wireBody = b
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})

	custom := &wrcProbeEncoder{out: `{"custom":true}`}
	c := newTestClient(t, srv)
	sink := &wrcOverrideLogSink{}
	c.SetLogger(logr.New(sink))
	c.SetEncoder("application/json", custom) // overrides the built-in registration
	t.Cleanup(wrcReleaseIdleConns)

	// T-38 log half (spec: "V(2) 日志一条"): the same-key override MUST emit
	// exactly one V(2) line — literal message, whitelist kv fields.
	overrides := sink.find(2, "resty: encoder registration overridden")
	require.Len(t, overrides, 1,
		"T-38: a same-key SetEncoder override MUST emit exactly one V(2) log line")
	ct, hasCT := overrides[0].kvValue("content_type")
	assert.True(t, hasCT && ct == "application/json",
		"13-obs §2.3: the override trace carries content_type")
	hid, hasHID := overrides[0].kvValue("hook_id")
	assert.True(t, hasHID && hid == HookIDRequestEncoder,
		"13-obs §2.3: the override trace carries hook_id (HK-008)")

	// No explicit Content-Type: a struct/map body defaults to
	// application/json, which now routes to the custom encoder.
	_, err := c.R().SetBody(map[string]string{"a": "b"}).Post("/")
	require.NoError(t, err)

	assert.Equal(t, int32(1), custom.calls.Load(),
		"§6.3.5 same-key override: the later registration replaces the built-in")

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, `{"custom":true}`, string(wireBody),
		"the custom encoder's output reached the wire — the built-in JSON encoder did NOT run")
	assert.NotEqual(t, `{"a":"b"}`, string(wireBody),
		"sanity: the built-in encoder would have produced the plain JSON rendering")
}

// TestEncoder_NotFound_CodecError is T-39 (hook spec §9.1, §4.3.5): a
// request Content-Type with no registered encoder and no built-in fallback
// MUST short-circuit with *CodecError{Op:"encode", NotFound:true} and fire
// HK-003; the request MUST NOT be sent (silent degradation is forbidden).
func TestEncoder_NotFound_CodecError(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	c := newTestClient(t, srv)
	var onErrorCalls atomic.Int32
	var hookErr error
	c.OnError(func(_ context.Context, _ *Request, resp *Response, err error) {
		onErrorCalls.Add(1)
		hookErr = err
		assert.Nil(t, resp, "encoding failed before any response existed (§4.3.2 e-encode)")
	})
	t.Cleanup(wrcReleaseIdleConns)

	_, err := c.R().
		SetHeader("Content-Type", "application/x-unknown").
		SetBody(map[string]string{"k": "v"}).
		Post("/")
	require.Error(t, err)

	var codecErr *CodecError
	require.True(t, errors.As(err, &codecErr), "§4.3.5: the miss surfaces as *CodecError")
	assert.Equal(t, "encode", codecErr.Op)
	assert.True(t, codecErr.NotFound, "§4.3.5: registry and built-in fallback both missed")
	assert.False(t, codecErr.Panicked)
	assert.Equal(t, "application/x-unknown", codecErr.ContentType,
		"§4.3.5: ContentType carries the normalized lookup key")
	assert.ErrorIs(t, err, ErrCodecNotFound, "Unwrap keeps the sentinel reachable")

	assert.Equal(t, int32(1), onErrorCalls.Load(), "§4.3.3: HK-003 MUST fire on a codec failure")
	require.Error(t, hookErr)
	var hookCodecErr *CodecError
	assert.True(t, errors.As(hookErr, &hookCodecErr) && hookCodecErr.NotFound,
		"HK-003 observes the final wrapped *CodecError (§7.4 rule 4)")
	assert.Equal(t, int32(0), hits.Load(), "the request MUST NOT be sent after the encode miss")
}

// TestRequestBuilt_WireMutationTakesEffect is T-44 (hook spec §9.1, §3.2.4,
// §4.1.1 HK-010): httpReq.Host set inside HK-010 MUST reach the wire as-is —
// the engine MUST NOT recompute or overwrite it after the hook ran. This is
// the virtual-host capability (Host field decoupled from URL.Host) that the
// resty chain API deliberately does not cover; the SSRF re-check guards
// URL.Host only (§7.1), so the default SetAllowHostOverride(true) — and the
// armed false gate alike — does not block a Host-field (not URL.Host) rewrite.
func TestRequestBuilt_WireMutationTakesEffect(t *testing.T) {
	var mu sync.Mutex
	var gotHost, gotPath string
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotHost = r.Host
		gotPath = r.URL.Path
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})

	c := newTestClient(t, srv) // SetAllowHostOverride defaults to true (D-37); a Host-field rewrite is legal either way
	c.OnRequestBuilt(func(_ context.Context, httpReq *http.Request) error {
		httpReq.Host = "virtual.t44.example" // §3.2.4: httpReq.Host is writable ✅
		return nil
	})
	t.Cleanup(wrcReleaseIdleConns)

	resp, err := c.R().Get("/t44")
	require.NoError(t, err, "the Host field mutation is legal under the default SSRF gate (URL.Host unchanged)")
	require.NotNil(t, resp)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, "virtual.t44.example", gotHost,
		"§3.2.4/§4.1.1: the hook's Host value MUST be what the server sees — no engine recomputation")
	assert.Equal(t, "/t44", gotPath, "the connection target (URL) is untouched")
}

// TestRequestBuilt_HostRecheck_SSRF is T-46 (hook spec §9.1, §7.1): with
// SetAllowHostOverride(false), an HK-010 hook rewriting the wire URL host
// MUST trip the engine's post-hook host re-check: short-circuit error, the
// request MUST NOT be sent (server zero-hit assertion) and HK-003 fires on
// the final failure exit (§5.1.2 step 9).
func TestRequestBuilt_HostRecheck_SSRF(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	c := newTestClient(t, srv)
	c.SetAllowHostOverride(false) // §7.1 SSRF gate armed (explicit per the spec row)
	c.OnRequestBuilt(func(_ context.Context, httpReq *http.Request) error {
		// Malicious/buggy hook: divert the connection target. 127.0.0.1:1
		// is used instead of an external host so a missing gate fails fast
		// (connection refused) instead of hitting DNS.
		httpReq.URL.Host = "127.0.0.1:1"
		return nil
	})
	var onErrorCalls atomic.Int32
	c.OnError(func(_ context.Context, _ *Request, resp *Response, err error) {
		onErrorCalls.Add(1)
		assert.Nil(t, resp, "no response was ever received on the re-check short-circuit")
		assert.Error(t, err)
	})
	t.Cleanup(wrcReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.Error(t, err, "§7.1: the host re-check MUST short-circuit with an error")
	assert.Contains(t, err.Error(), "host",
		"the engine error identifies the rejected host override (message wording is engine-level)")
	assert.Nil(t, resp.RawResponse(), "the request MUST NOT be sent")
	assert.Equal(t, int32(0), hits.Load(),
		"T-46 server zero-hit assertion: the original server MUST never see the request")
	assert.Equal(t, int32(1), onErrorCalls.Load(),
		"§5.1.2: the engine-level failure fires HK-003 exactly once")
}

// TestRequestBuilt_RunsPerAttempt is T-47 (hook spec §9.1, §4.1.1 HK-010):
// across two retry rounds HK-010 MUST fire on every attempt, each time with
// the freshly built *http.Request of that round (never a reused object).
func TestRequestBuilt_RunsPerAttempt(t *testing.T) {
	fs := newFaultServer(t, wrcFault500) // call 1 → 500, call 2 → default 200

	var mu sync.Mutex
	var seen []*http.Request
	c := New().SetBaseURL(fs.URL)
	c.SetRetryCount(1).
		SetBackoffFunc(FixedBackoff(time.Millisecond)).
		AddRetryCondition(wrcRetryOn5xx).
		OnRequestBuilt(func(_ context.Context, httpReq *http.Request) error {
			mu.Lock()
			seen = append(seen, httpReq)
			mu.Unlock()
			return nil
		})
	t.Cleanup(wrcReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode(), "the second attempt succeeds")

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, seen, 2, "§4.1.1: HK-010 fires on EVERY attempt (2 rounds → 2 calls)")
	assert.NotSame(t, seen[0], seen[1],
		"each round's hook call MUST act on a freshly built *http.Request")

	fs.mu.Lock()
	calls := fs.callIdx
	fs.mu.Unlock()
	assert.Equal(t, 2, calls, "the server saw both attempts")
}

// TestResourceSafety_BodyClosedOnHookError is T-48 (hook spec §9.1, §5.4.2):
// when HK-002 returns an error the cleanup defer MUST still drain and close
// the response body — the keep-alive connection stays reusable (proven by
// the next request landing on the same RemoteAddr) — and
// resp.RawResponse().Body.Close() MUST be idempotent for callers.
func TestResourceSafety_BodyClosedOnHookError(t *testing.T) {
	remotes := &wrcRemoteLog{}
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		remotes.add(r.RemoteAddr)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})

	c := newTestClient(t, srv)
	t.Cleanup(wrcReleaseIdleConns)

	errBoom := errors.New("t48-boom")
	r1 := c.R()
	r1.OnAfterResponse(func(context.Context, *Request, *Response) error { return errBoom })
	resp1, err1 := r1.Get("/")
	require.Error(t, err1)

	var hookErr *HookError
	require.True(t, errors.As(err1, &hookErr), "the HK-002 short-circuit surfaces as *HookError")
	assert.Equal(t, "HK-002", hookErr.HookID)
	assert.False(t, hookErr.Panicked)
	assert.ErrorIs(t, err1, errBoom, "Unwrap keeps the hook's sentinel reachable (T-33 rule)")

	require.NotNil(t, resp1, "the HK-002 error path returns the response alongside the error")
	raw := resp1.RawResponse()
	require.NotNil(t, raw)
	// The engine already drained+closed the body (§5.4.2); Close MUST be
	// idempotent and MUST NOT panic for a hook/caller that closes again.
	assert.NoError(t, raw.Body.Close(), "first explicit Close: idempotent no-op")
	assert.NoError(t, raw.Body.Close(), "second explicit Close: still idempotent")

	// Connection reuse proves the body was drained and closed by the engine
	// despite the hook error (§5.4.2 cleanup covers the short-circuit path).
	resp2, err2 := c.R().Get("/")
	require.NoError(t, err2)
	require.NotNil(t, resp2)

	got := remotes.all()
	require.Len(t, got, 2)
	assert.Equal(t, got[0], got[1],
		"the keep-alive connection stayed reusable — the body was drained and closed")
}

// TestResourceSafety_BodyClosedOnPanic is T-49 (hook spec §9.1, §5.4.1,
// §5.4.2): on hook panic paths the response body MUST end up closed and —
// under -race — the server-side connection count MUST return to zero.
// HK-001 panic (request never sent: no connection is ever opened) and HK-002
// panic (response buffered: the outer-frame cleanup defer closes the body
// even though the panic unwound through the recover guard) are both pinned.
func TestResourceSafety_BodyClosedOnPanic(t *testing.T) {
	var hits atomic.Int32
	srv, ctr := wrcNewConnCountingServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})

	t.Run("HK-001 panic: request never sent, no connection opened", func(t *testing.T) {
		c := New().SetBaseURL(srv.URL)
		c.OnBeforeRequest(func(context.Context, *Request) error { panic("t49-boom-a") })
		t.Cleanup(wrcReleaseIdleConns)

		resp, err := c.R().Get("/")
		require.Error(t, err)

		var hookErr *HookError
		require.True(t, errors.As(err, &hookErr))
		assert.True(t, hookErr.Panicked, "§4.3.3: the panic surfaces as *HookError{Panicked:true}")
		assert.Equal(t, "HK-001", hookErr.HookID)
		assert.Nil(t, resp.RawResponse(), "no response exists on the pre-send panic path")
		assert.Equal(t, int32(0), hits.Load(), "the request MUST NOT be sent")
		assert.Equal(t, 0, int(ctr.open.Load()), "no connection was ever opened")
	})

	t.Run("HK-002 panic: body closed by the cleanup frame, conns to zero", func(t *testing.T) {
		// Own transport clone: the idle pool is released deterministically
		// so the connection count MUST drop to zero (goleak-clean).
		tr := http.DefaultTransport.(*http.Transport).Clone()
		t.Cleanup(tr.CloseIdleConnections)

		c := New().SetBaseURL(srv.URL)
		c.SetTransport(tr)
		c.OnAfterResponse(func(context.Context, *Request, *Response) error { panic("t49-boom-b") })

		resp, err := c.R().Get("/")
		require.Error(t, err)

		var hookErr *HookError
		require.True(t, errors.As(err, &hookErr))
		assert.True(t, hookErr.Panicked)
		assert.Equal(t, "HK-002", hookErr.HookID)
		assert.Equal(t, int32(1), hits.Load())

		// Body MUST already be closed (§5.4.1: the cleanup defer sits in an
		// outer frame, so the panic path cannot skip it).
		require.NotNil(t, resp)
		raw := resp.RawResponse()
		require.NotNil(t, raw)
		_, readErr := io.ReadAll(raw.Body)
		assert.Error(t, readErr, "reading the raw body MUST fail — it is already closed")

		// Release the pooled connection; the server-side count MUST go to
		// zero (hook spec T-49: "-race 下连接计数 MUST 归零").
		tr.CloseIdleConnections()
		wrcWaitConnsOpen(t, ctr, 0)
	})
}

// TestResourceSafety_CleanupBeforeOnError is T-50 (hook spec §9.1, §5.4.1):
// cleanup precedes notification — by the time HK-003 runs, the response
// body MUST already be drained and closed; reading it inside the hook MUST
// return "http: read on closed response body" (net/http's unexported
// errReadOnClosedResBody, not http.ErrBodyReadAfterClose).
func TestResourceSafety_CleanupBeforeOnError(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})

	c := newTestClient(t, srv)
	c.OnAfterResponse(func(context.Context, *Request, *Response) error {
		return errors.New("t50-boom") // short-circuit with a non-nil resp (HK-002 path)
	})

	var onErrorCalls atomic.Int32
	var readErr error
	var sawResp bool
	c.OnError(func(_ context.Context, _ *Request, resp *Response, _ error) {
		onErrorCalls.Add(1)
		if resp != nil && resp.RawResponse() != nil {
			sawResp = true
			_, readErr = io.ReadAll(resp.RawResponse().Body)
		}
	})
	t.Cleanup(wrcReleaseIdleConns)

	_, err := c.R().Get("/")
	require.Error(t, err)

	assert.Equal(t, int32(1), onErrorCalls.Load(), "HK-003 fired once on the final failure")
	require.True(t, sawResp, "§4.3.3: the HK-002 short-circuit passes a non-nil resp to HK-003")
	require.Error(t, readErr, "§5.4.1: the body MUST already be closed when HK-003 runs")
	assert.EqualError(t, readErr, "http: read on closed response body",
		"T-50 pins the exact stdlib client-side closed-body read error (transport.go "+
			"errReadOnClosedResBody; note http.ErrBodyReadAfterClose is a DIFFERENT message)")
}

// TestResourceSafety_CtxCancelClosesBody is T-52 (hook spec §9.1, §5.4.6):
// canceling the ctx mid-body MUST abort immediately — the engine closes the
// response body (the deferred single cleanup point covers the failed
// buffering read) and the connection is destroyed, not left dangling: the
// server-side open connection count MUST return to zero.
func TestResourceSafety_CtxCancelClosesBody(t *testing.T) {
	const declaredLen = 1 << 20 // 1 MiB declared, only a first chunk is sent

	writing := make(chan struct{})
	var writeOnce sync.Once
	srv, ctr := wrcNewConnCountingServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(declaredLen))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(make([]byte, 4096)) // first chunk, then stall
		w.(http.Flusher).Flush()
		writeOnce.Do(func() { close(writing) })
		// Hold the body open until the client cancels (safety timeout so a
		// broken cancel can never wedge the server goroutine / httptest
		// Close during cleanup).
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
	})

	tr := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(tr.CloseIdleConnections)

	c := New().SetBaseURL(srv.URL)
	c.SetTransport(tr)
	t.Cleanup(wrcReleaseIdleConns)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-writing: // server sent headers + first chunk
		case <-time.After(5 * time.Second):
		}
		// Let the client receive the headers and block inside the buffering
		// read, so the cancellation definitely hits the mid-body window.
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	resp, err := c.R().SetContext(ctx).Get("/")
	require.Error(t, err, "§5.4.6: ctx cancellation aborts the request immediately")
	assert.ErrorIs(t, err, context.Canceled, "§4.3.3: the cancellation error reaches the caller")

	// The headers had arrived, so the engine owned a response body; the
	// cleanup defer MUST have closed it before Do returned (§5.4.6 "ctx 取消
	// 即关").
	require.NotNil(t, resp)
	raw := resp.RawResponse()
	require.NotNil(t, raw, "the response was received before the cancel landed")
	_, readErr := io.ReadAll(raw.Body)
	assert.Error(t, readErr, "the body MUST already be closed when Do returns")

	// The canceled connection is destroyed, not parked: the server-side open
	// connection count MUST return to zero.
	wrcWaitConnsOpen(t, ctr, 0)
}

// TestSyncPool_NoCrossRequestLeak is T-53 (hook spec §9.1, §5.3.2): the
// CVE-2023-45286 regression guard. Three arms:
//  1. reflect: the resty-owned type graph (Client/Request/Response closure)
//     MUST NOT contain a sync.Pool — *Request/*Response are never pooled;
//  2. every R()/response is a fresh heap object (no recycled instances);
//  3. under high concurrency (128 goroutines, in-flight semaphore ≤64 per
//     the Windows-hardening pattern of client_transport_test.go T-85) the
//     per-request body buffers MUST NOT cross-talk.
func TestSyncPool_NoCrossRequestLeak(t *testing.T) {
	t.Run("no sync.Pool in the resty type graph (CVE-2023-45286)", func(t *testing.T) {
		for _, typ := range []reflect.Type{
			reflect.TypeOf(Client{}),
			reflect.TypeOf(Request{}),
			reflect.TypeOf(Response{}),
		} {
			path := wrcFindSyncPool(typ, typ.Name(), map[reflect.Type]bool{}, 0)
			assert.Empty(t, path,
				"§5.3.2: MUST NOT pool *Request/*Response — sync.Pool found at %q; "+
					"only ≤64KiB internal byte buffers may ever be pooled", path)
		}
	})

	expected := func(i int) string {
		return fmt.Sprintf("payload-%03d", i) + strings.Repeat("x", i%97)
	}
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		i, _ := strconv.Atoi(r.URL.Query().Get("i"))
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte(expected(i)))
	})

	tr := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(tr.CloseIdleConnections)
	c := New().SetBaseURL(srv.URL)
	c.SetTransport(tr)

	t.Run("fresh instances per request", func(t *testing.T) {
		r1, r2 := c.R(), c.R()
		assert.NotSame(t, r1, r2, "§5.3.2: every R() allocates a fresh *Request")

		resp1, err1 := c.R().Get("/?i=1")
		require.NoError(t, err1)
		resp2, err2 := c.R().Get("/?i=2")
		require.NoError(t, err2)
		assert.NotSame(t, resp1, resp2, "§5.3.2: every response is a fresh *Response")
	})

	t.Run("no body-buffer cross-talk under concurrency", func(t *testing.T) {
		const workers = 128
		const maxInFlight = 64
		sem := make(chan struct{}, maxInFlight)
		var wg sync.WaitGroup
		for i := range workers {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()

				resp, err := c.R().Get("/?i=" + strconv.Itoa(i))
				if !assert.NoError(t, err, "worker %d", i) {
					return
				}
				assert.Equal(t, expected(i), resp.String(),
					"worker %d: body buffers MUST NOT cross-talk between concurrent requests", i)
			}(i)
		}
		wg.Wait()
	})
}
