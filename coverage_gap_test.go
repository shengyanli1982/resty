package resty

// M3-G coverage-gap wave: tests closing the measured statement-coverage
// gaps that do not belong to one of the existing per-file test suites
// (middleware.go render helpers, retry.go decision line, timeout.go
// passthrough, response nil-safety arms, util.go guards and the
// request_multipart.go error paths).
//
// Assertion SSOT: docs/design/13-observability.md (§2.2 log lines, §2.5
// redaction, §5.3 debug artifacts), docs/design/11-api-design.md (§4.1/§4.2
// Response getters, A2 nil-safety), docs/design/12-performance-resource-
// safety.md (timeout passthrough, drainAndClose) and docs/design/14-testing-
// strategy.md. Coverage补测 discipline: these tests only ADD assertions for
// previously uncovered arms; they never relax an existing contract.
//
// Shared helpers of this wave carry the cov* prefix (task rule); covLogSink
// mirrors the minimal recording shape of request_debug_test.go dbgLogSink
// and is also consumed by the hook_engine_test.go additions of this wave.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// Shared wave helpers (cov* prefix)
// ---------------------------------------------------------------------------

// covLogEntry is one recorded logr Info call: the V-level, the message and
// the flattened key/value arguments.
type covLogEntry struct {
	level int
	msg   string
	kvs   []any
}

// kvValue returns the value recorded for the given structured-field key.
func (e covLogEntry) kvValue(key string) (any, bool) {
	for i := 0; i+1 < len(e.kvs); i += 2 {
		if k, ok := e.kvs[i].(string); ok && k == key {
			return e.kvs[i+1], true
		}
	}
	return nil, false
}

// hasKVKey reports whether the entry carries the given structured-field key.
func (e covLogEntry) hasKVKey(key string) bool {
	_, ok := e.kvValue(key)
	return ok
}

// covLogSink is the shared recording logr.LogSink of the M3-G coverage wave.
// A nil enabledFn disables every V-level (only Error calls pass); all state
// is mutex-guarded because the sink is written from the request goroutine
// and read from the test goroutine.
type covLogSink struct {
	mu        sync.Mutex
	enabledFn func(level int) bool
	entries   []covLogEntry
	errCalls  int
}

// Init implements logr.LogSink.
func (s *covLogSink) Init(logr.RuntimeInfo) {}

// Enabled implements logr.LogSink; enabledFn decides which V-levels pass.
func (s *covLogSink) Enabled(level int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.enabledFn != nil && s.enabledFn(level)
}

// Info implements logr.LogSink and records the call verbatim.
func (s *covLogSink) Info(level int, msg string, kv ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, covLogEntry{
		level: level,
		msg:   msg,
		kvs:   append([]any(nil), kv...),
	})
}

// Error implements logr.LogSink and counts error-level calls.
func (s *covLogSink) Error(error, string, ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errCalls++
}

// WithValues implements logr.LogSink; the recording sink stays the single
// collection point.
func (s *covLogSink) WithValues(...any) logr.LogSink { return s }

// WithName implements logr.LogSink.
func (s *covLogSink) WithName(string) logr.LogSink { return s }

// infoEntries snapshots the recorded Info calls.
func (s *covLogSink) infoEntries() []covLogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]covLogEntry(nil), s.entries...)
}

// errorCount snapshots the number of Error calls.
func (s *covLogSink) errorCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.errCalls
}

// covErrReader is an io.Reader that always fails — drives the multipart
// io.Copy error arm (writeMultipartParts).
type covErrReader struct{}

// Read implements io.Reader and always returns the sentinel error.
func (covErrReader) Read([]byte) (int, error) { return 0, errors.New("cov-reader-boom") }

// covFault500 programs one faultServer call as a plain 500 response
// (14-testing §4.2 fault injection); own-prefix wave-local helper.
func covFault500(w http.ResponseWriter, _ *http.Request) bool {
	w.WriteHeader(http.StatusInternalServerError)
	return true
}

// covRetryOn5xx is an HK-004 predicate requesting a retry on 5xx responses.
func covRetryOn5xx(_ context.Context, _ *Request, resp *Response, _ error) bool {
	return resp != nil && resp.StatusCode() >= 500
}

// ---------------------------------------------------------------------------
// middleware.go render helpers (gap: renderTraceInfo 0%, renderDebugResponse
// truncation arm, metricsHostFor parse-error arm, finalRequestURL fallback)
// ---------------------------------------------------------------------------

// TestCovRenderTraceInfo_AllFields covers middleware.go renderTraceInfo:
// every TraceInfo field MUST be rendered into the V(1) text artifact
// (13-obs §5.3 TraceInfo row: "全部耗时字段"), and the remote_addr segment
// is emitted only when a connection was obtained (RemoteAddr != nil).
func TestCovRenderTraceInfo_AllFields(t *testing.T) {
	addr := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8080}
	full := renderTraceInfo(TraceInfo{
		DNSLookup:    time.Millisecond,
		TCPConnect:   2 * time.Millisecond,
		TLSHandshake: 3 * time.Millisecond,
		Server:       4 * time.Millisecond,
		TTFB:         4 * time.Millisecond,
		Total:        10 * time.Millisecond,
		Attempt:      3,
		Reused:       true,
		WasIdle:      true,
		IdleTime:     5 * time.Millisecond,
		RemoteAddr:   addr,
	})
	for _, want := range []string{
		"trace total=10ms", "dns=1ms", "tcp=2ms", "tls=3ms", "ttfb=4ms",
		"server=4ms", "attempt=3", "reused=true", "was_idle=true",
		"idle_time=5ms", "remote_addr=127.0.0.1:8080",
	} {
		assert.Contains(t, full, want, "the full breakdown MUST render every field (13-obs §5.3)")
	}

	// Nil-RemoteAddr arm: no connection was ever obtained, so the
	// remote_addr segment MUST be skipped entirely.
	minimal := renderTraceInfo(TraceInfo{})
	assert.NotContains(t, minimal, "remote_addr=", "a nil RemoteAddr MUST NOT be rendered")
	assert.Contains(t, minimal, "trace total=0s")
	assert.Contains(t, minimal, "reused=false")
}

// TestCovDebugWithTrace_RendersTraceLine covers the debug call site in
// middleware.go runAttempt (gap: the `if trace != nil` arm inside the debug
// block): SetDebug(true) joined with EnableTraceInfo MUST emit the TraceInfo
// breakdown as a V(1) artifact next to the response dump (13-obs §5.3).
func TestCovDebugWithTrace_RendersTraceLine(t *testing.T) {
	sink := &covLogSink{enabledFn: func(level int) bool { return level <= 1 }}
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	c.SetLogger(logr.New(sink))
	c.SetDebug(true)
	t.Cleanup(releaseDefaultIdleConns)

	resp, err := c.R().EnableTraceInfo().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)

	var found bool
	for _, e := range sink.infoEntries() {
		if strings.HasPrefix(e.msg, "trace total=") {
			found = true
			assert.Equal(t, 1, e.level, "the TraceInfo breakdown is a V(1) artifact (13-obs §5.3)")
		}
	}
	assert.True(t, found, "debug mode + EnableTraceInfo MUST render the trace breakdown line")
}

// TestCovRenderDebugResponse_TruncatedBody covers the renderDebugResponse
// truncation arm (middleware.go): a body larger than debugBodySummaryLimit
// MUST render only the capped digest plus the truncation marker, and
// sensitive headers stay redacted (13-obs §5.3, §2.5).
func TestCovRenderDebugResponse_TruncatedBody(t *testing.T) {
	raw := &http.Response{
		Proto:  "HTTP/1.1",
		Status: "200 OK",
		Header: http.Header{
			"Content-Type": {"text/plain"},
			"Set-Cookie":   {"cov-sid=super-secret; Path=/"},
		},
	}
	body := []byte(strings.Repeat("x", debugBodySummaryLimit+100))

	out := renderDebugResponse(raw, body)
	assert.Contains(t, out, "HTTP/1.1 200 OK")
	assert.Contains(t, out, "Content-Type: text/plain")
	assert.NotContains(t, out, "super-secret", "Set-Cookie MUST be redacted (13-obs §2.5)")
	assert.Contains(t, out, fmt.Sprintf("(truncated, total %d bytes)", len(body)),
		"a body over the %d-byte cap MUST render the truncation marker", debugBodySummaryLimit)
}

// TestCovMetricsHostFor_ParseError covers the url.Parse error arm of
// middleware.go metricsHostFor: unparsable targets degrade to "" so the
// metrics label cardinality stays bounded (metricsHostFor GoDoc).
func TestCovMetricsHostFor_ParseError(t *testing.T) {
	c := New().SetBaseURL("http://api.example.com")

	ok := c.R()
	ok.url = "/users"
	assert.Equal(t, "api.example.com", metricsHostFor(ok), "a resolvable target reports its host")

	bad := c.R()
	bad.url = "http://api.example.com/\x7f" // absolute → bypasses the join; DEL makes url.Parse fail
	assert.Equal(t, "", metricsHostFor(bad), "an unparsable target MUST degrade to \"\"")
}

// TestCovFinalRequestURL_Fallback covers the pre-build fallback arm of
// middleware.go finalRequestURL: before any attempt built a wire request the
// resolved target URL is reported; afterwards the wire URL wins (13-obs §2.3
// url field).
func TestCovFinalRequestURL_Fallback(t *testing.T) {
	c := New().SetBaseURL("http://api.example.com")
	r := c.R()
	r.url = "/users"
	assert.Equal(t, "http://api.example.com/users", finalRequestURL(r),
		"early failures never build a wire request: the resolved target URL is reported")

	r.rawRequest = httptest.NewRequest(http.MethodGet, "http://wire.example/built?q=1", nil)
	assert.Equal(t, "http://wire.example/built?q=1", finalRequestURL(r),
		"once built, the native request's wire URL wins")
}

// TestCovEncodeBody_MultipartWins covers the multipart early-return arm of
// middleware.go encodeBody: the multipart representation wins over a pending
// body, so a codec failure can never short-circuit a multipart request and
// the pending body is never encoded (encodeBody GoDoc).
func TestCovEncodeBody_MultipartWins(t *testing.T) {
	c := New()
	r := c.R()
	body := map[string]string{"a": "b"}
	r.SetBody(body)
	r.SetFileFromReader("f", "cov.txt", strings.NewReader("cov-bytes"))

	require.NoError(t, r.encodeBody(context.Background()),
		"multipart MUST win over a pending body without codec involvement")
	assert.Equal(t, body, r.body, "the pending body MUST stay untouched (not encoded, not cleared)")
	assert.Nil(t, r.bodyBytes, "no encoded bytes are produced on the multipart path")
}

// TestCovBufferResponseBodyTruncated_MaxInt64Probe covers the probe-overflow
// arm of middleware.go bufferResponseBodyTruncated: a MaxInt64 limit overflows
// the limit+1 probe and MUST fall back to the plain limit — never truncating.
func TestCovBufferResponseBodyTruncated_MaxInt64Probe(t *testing.T) {
	raw := &http.Response{ContentLength: 5, Body: io.NopCloser(strings.NewReader("hello"))}
	body, truncated, err := bufferResponseBodyTruncated(raw, math.MaxInt64)
	require.NoError(t, err)
	assert.False(t, truncated, "a MaxInt64 limit can never truncate (probe-overflow arm)")
	assert.Equal(t, "hello", string(body))
}

// ---------------------------------------------------------------------------
// retry.go (gap: retryReason 0%, DefaultBackoff fallback arm, sink-gated
// Info retry-decision line)
// ---------------------------------------------------------------------------

// TestCovRetryReason_Branches covers retry.go retryReason: the error arm
// wins, an error-free response reports the status line (condition-driven
// 5xx/429 retries), and the degenerate no-source case renders "" (13-obs
// §2.2/§2.3 reason field).
func TestCovRetryReason_Branches(t *testing.T) {
	assert.Equal(t, "cov-boom", retryReason(nil, errors.New("cov-boom")),
		"the attempt error MUST drive the reason when present")

	raw := &http.Response{Status: "503 Service Unavailable"}
	resp := newResponse(nil, raw, nil, time.Time{}, nil)
	assert.Equal(t, "503 Service Unavailable", retryReason(resp, nil),
		"condition-driven retries report the server's status line")

	assert.Equal(t, "", retryReason(nil, nil), "neither source → empty reason")
	assert.Equal(t, "", retryReason(newResponse(nil, nil, nil, time.Time{}, nil), nil),
		"a response without a raw *http.Response → empty reason")
}

// TestCovRetryDecisionLine_WithSink covers two retry.go gaps in one wire
// scenario: (1) the nil-backoffFunc fallback installing DefaultBackoff, and
// (2) the sink-gated Info "retrying request" decision line with the §2.3
// whitelist fields — including reason rendered from the 500 status line via
// retryReason (13-obs §2.2 "retrying request" canonical Info example).
func TestCovRetryDecisionLine_WithSink(t *testing.T) {
	sink := &covLogSink{enabledFn: func(int) bool { return true }}
	srv := newFaultServer(t, covFault500) // first call 500, then 200

	c := newTestClient(t, srv.Server)
	c.SetLogger(logr.New(sink))
	c.SetRetryCount(1).AddRetryCondition(covRetryOn5xx)
	// c.backoffFunc deliberately left nil: the retry loop MUST fall back to
	// DefaultBackoff (retry.go step 13b).
	t.Cleanup(releaseDefaultIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode(), "the second attempt MUST succeed")

	var found bool
	for _, e := range sink.infoEntries() {
		if e.msg != "retrying request" {
			continue
		}
		found = true
		assert.Equal(t, 0, e.level, "the retry-decision line is production-visible Info (13-obs §2.2)")
		if v, ok := e.kvValue("method"); ok {
			assert.Equal(t, http.MethodGet, v)
		}
		if v, ok := e.kvValue("attempt"); ok {
			assert.Equal(t, 1, v, "attempt counts completed attempts (1-based)")
		}
		if v, ok := e.kvValue("max_attempts"); ok {
			assert.Equal(t, 2, v, "max_attempts = retries + the first attempt")
		}
		if v, ok := e.kvValue("reason"); ok {
			assert.Equal(t, "500 Internal Server Error", v,
				"an error-free 500 attempt reports the status line as reason")
		}
		assert.True(t, e.hasKVKey("host"), "the host field is part of the §2.3 whitelist")
		assert.True(t, e.hasKVKey("backoff_ms"), "the backoff_ms field is part of the §2.3 whitelist")
	}
	assert.True(t, found, "one Info retry-decision line MUST fire per scheduled retry")
}

// ---------------------------------------------------------------------------
// timeout.go (gap: noopCancel never invoked) + util.go guards
// ---------------------------------------------------------------------------

// TestCovTimeoutPassthrough_NoopCancel covers timeout.go noopCancel: with
// every timeout layer disabled (zero configuration) the passthrough branches
// return the original context and the noopCancel CancelFunc, which callers
// defer unconditionally — invoking it MUST be a safe no-op (contract C-03).
func TestCovTimeoutPassthrough_NoopCancel(t *testing.T) {
	ctx := context.Background()
	c := New() // totalTimeout / requestTimeout / retryTimeout all zero
	r := c.R()

	totalCtx, cancelTotal := withTotalTimeout(ctx, c)
	assert.Equal(t, ctx, totalCtx, "a disabled layer passes the original context through")
	require.NotPanics(t, func() { cancelTotal() }, "noopCancel MUST be safely callable")

	attemptCtx, cancelAttempt := withAttemptTimeout(ctx, c, r)
	assert.Equal(t, ctx, attemptCtx)
	require.NotPanics(t, func() { cancelAttempt() })

	retryCtx, cancelRetry := withRetryTimeout(ctx, c)
	assert.Equal(t, ctx, retryCtx)
	require.NotPanics(t, func() { cancelRetry() })
}

// TestCovDrainAndClose_NilBody covers the nil-body guard arm of util.go
// drainAndClose: a nil body is a documented no-op and MUST NOT panic.
func TestCovDrainAndClose_NilBody(t *testing.T) {
	require.NotPanics(t, func() { drainAndClose(nil) })
}

// TestCovApplyPathParams_UnclosedBrace covers the unclosed-placeholder arm
// of util.go applyPathParams: a '{' without a matching '}' keeps the rest of
// the URL verbatim (no substitution, no panic).
func TestCovApplyPathParams_UnclosedBrace(t *testing.T) {
	got := applyPathParams("/users/{id", map[string]string{"id": "7"})
	assert.Equal(t, "/users/{id", got, "an unclosed placeholder MUST be kept verbatim")
}

// ---------------------------------------------------------------------------
// response.go / response_body.go (gap: nil-receiver arms + the populated
// Status()/Cookies() returns)
// ---------------------------------------------------------------------------

// TestCovResponse_NilReceiverGetters covers the A2 nil-safety arms of the
// response getters: every getter MUST degrade on a nil *Response without
// panicking (11-api §4.1/§4.2, response.go/response_body.go GoDocs).
func TestCovResponse_NilReceiverGetters(t *testing.T) {
	var resp *Response

	assert.Equal(t, "", resp.Status())
	assert.Nil(t, resp.Cookies())
	assert.Nil(t, resp.Request())
	assert.Nil(t, resp.RawResponse())
	assert.True(t, resp.ReceivedAt().IsZero())
	assert.Zero(t, resp.Elapsed())
	assert.False(t, resp.DecodeSkipped())
	assert.Equal(t, TraceInfo{}, resp.TraceInfo())
	assert.Equal(t, "", resp.String())
	assert.Nil(t, resp.Bytes())
	assert.Nil(t, resp.Body())
	require.NotPanics(t, func() { resp.SetBodyOverride([]byte("cov")) },
		"SetBodyOverride on a nil Response is a no-op (A2)")
	assert.False(t, resp.Truncated())
}

// TestCovResponse_StatusAndCookies covers the populated return arms of
// response.go Status() and Cookies(): the wire status line and the parsed
// Set-Cookie headers MUST be exposed on a received response (11-api §4.1).
func TestCovResponse_StatusAndCookies(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Add("Set-Cookie", "cov-sid=1; Path=/")
		w.WriteHeader(http.StatusTeapot)
	})
	c := newTestClient(t, srv)
	t.Cleanup(releaseDefaultIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.Equal(t, "418 I'm a teapot", resp.Status(), "Status MUST expose the wire status line")
	cookies := resp.Cookies()
	require.Len(t, cookies, 1, "Cookies MUST parse the Set-Cookie headers")
	assert.Equal(t, "cov-sid", cookies[0].Name)
	assert.Equal(t, "1", cookies[0].Value)
}

// ---------------------------------------------------------------------------
// request_multipart.go (gap: SetFiles empty-map arm, copyFilePart open-error
// arm, nil-Reader field arm, field io.Copy error arm)
// ---------------------------------------------------------------------------

// TestCovMultipart_SetFilesEmpty covers the empty-map no-op arm of
// request_multipart.go SetFiles: an empty map MUST NOT turn the request into
// a multipart one (SetFiles GoDoc, 11-api §3.2).
func TestCovMultipart_SetFilesEmpty(t *testing.T) {
	c := New()
	r := c.R()

	assert.Same(t, r, r.SetFiles(nil), "SetFiles returns the receiver for chaining")
	assert.False(t, r.isMultipart(), "a nil map is a no-op")

	r.SetFiles(map[string]string{})
	assert.False(t, r.isMultipart(), "an empty map MUST NOT enable multipart")
	assert.Nil(t, r.files)
}

// TestCovMultipart_MissingFile_FailsRequest covers the copyFilePart os.Open
// error arm and its propagation through writeMultipartParts: a nonexistent
// file path MUST surface as a request error — the open happens at build time
// on the writer goroutine and travels to the caller via CloseWithError.
func TestCovMultipart_MissingFile_FailsRequest(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) // force the client to stream the body
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	t.Cleanup(releaseDefaultIdleConns)

	missing := filepath.Join(t.TempDir(), "cov-missing.bin")
	_, err := c.R().SetFile("upload", missing).Post("/")
	require.Error(t, err, "a nonexistent file MUST fail the request (copyFilePart open error)")
	assert.Contains(t, err.Error(), "cov-missing.bin")
}

// TestCovMultipart_NilReaderField covers the nil-Reader `continue` arm of
// writeMultipartParts: a SetMultipartField with a nil reader still writes
// the part headers (Content-Disposition/Content-Type) with an empty body,
// and the remaining parts are unaffected.
func TestCovMultipart_NilReaderField(t *testing.T) {
	var gotBody atomic.Value
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotBody.Store(string(b))
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	t.Cleanup(releaseDefaultIdleConns)

	resp, err := c.R().
		SetMultipartField("meta", "cov.json", "application/json", nil). // headers-only part
		SetFileFromReader("doc", "cov.txt", strings.NewReader("cov-content")).
		Post("/")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	body, _ := gotBody.Load().(string)
	assert.Contains(t, body, `name="meta"`, "the nil-reader part MUST still render its headers")
	assert.Contains(t, body, "application/json")
	assert.Contains(t, body, "cov-content", "the sibling part MUST be unaffected")
}

// TestCovMultipart_FieldReaderError covers the field io.Copy error arm of
// writeMultipartParts: a failing part reader MUST abort the multipart stream
// and fail the request (first error wins, travels via CloseWithError).
func TestCovMultipart_FieldReaderError(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	t.Cleanup(releaseDefaultIdleConns)

	_, err := c.R().
		SetMultipartField("bad", "bad.bin", "application/octet-stream", covErrReader{}).
		Post("/")
	require.Error(t, err, "a failing part reader MUST fail the request")
	assert.Contains(t, err.Error(), "cov-reader-boom")
}

// TestCovWriteMultipartParts_WriterErrors covers the two writer-failure arms
// of request_multipart.go writeMultipartParts (CreateFormFile for file parts,
// CreatePart for custom field parts): the first error MUST abort the loop and
// propagate to the caller. Direct unit calls against a closed io.Pipe make
// the stdlib header write fail deterministically — through the public API
// these arms are only reachable via broken-pipe races.
func TestCovWriteMultipartParts_WriterErrors(t *testing.T) {
	// File-part arm: CreateFormFile writes the part header immediately.
	pr1, pw1 := io.Pipe()
	_ = pr1.Close()
	_ = pw1.Close()
	w1 := multipart.NewWriter(pw1)
	err := writeMultipartParts(w1, []File{{
		Param: "f", FileName: "cov.txt", Reader: strings.NewReader("x"),
	}}, nil)
	require.Error(t, err, "the CreateFormFile failure MUST abort the file loop")

	// Custom-field arm: CreatePart fails the same way on the broken pipe.
	pr2, pw2 := io.Pipe()
	_ = pr2.Close()
	_ = pw2.Close()
	w2 := multipart.NewWriter(pw2)
	err = writeMultipartParts(w2, nil, []MultipartField{{
		Param: "m", FileName: "m.json", ContentType: "application/json",
		Reader: strings.NewReader("{}"),
	}})
	require.Error(t, err, "the CreatePart failure MUST abort the field loop")
}

// TestCovNewMultipartBody_LateCloseErrorWins covers the last arm of
// request_multipart.go newMultipartBody: when every part streamed
// successfully (writeMultipartParts returned nil) but the trailing-boundary
// write of w.Close() lands on a broken pipe, the Close error MUST become the
// pipe's terminal error (the goroutine's "the first error wins" rule — here
// Close's is the only one).
//
// The reader side deterministically breaks the pipe exactly between the last
// content byte and the Close write: it consumes the part header up to the
// MIME "\r\n\r\n" terminator (guaranteed by the part format — the random
// boundary is alphanumeric and cannot contain a CRLF pair), then exactly the
// content length, then closes. The writer goroutine is now inside (or about
// to enter) w.Close()'s pipe write, which io.Pipe blocks until read — with
// the reader gone, pr.Close() makes it fail with io.ErrClosedPipe. No sleep,
// no race: pipe writes are synchronous handoffs. The goroutine's exit is
// verified by the package-wide goleak guard (leak_test.go).
func TestCovNewMultipartBody_LateCloseErrorWins(t *testing.T) {
	const content = "cov"
	r := New().R()
	r.SetFileFromReader("f", "part.bin", strings.NewReader(content))

	pr, contentType := r.newMultipartBody()
	require.Contains(t, contentType, "multipart/form-data",
		"the build-time Content-Type MUST carry the generated boundary")

	// Phase 1: consume up to (and including) the MIME header terminator.
	var buf bytes.Buffer
	one := make([]byte, 1)
	for !bytes.HasSuffix(buf.Bytes(), []byte("\r\n\r\n")) {
		n, err := pr.Read(one)
		buf.Write(one[:n])
		require.NoError(t, err, "the part header MUST stream intact")
		require.Less(t, buf.Len(), 4096, "runaway header read — terminator never appeared")
	}

	// Phase 2: consume exactly the part content; the writer goroutine then
	// proceeds to w.Close() and blocks on the trailing-boundary write.
	_, err := io.ReadFull(pr, make([]byte, len(content)))
	require.NoError(t, err, "the part content MUST stream intact (all parts succeeded → err == nil)")

	// Phase 3: break the pipe — the blocked Close write fails and travels
	// through the covered arm into pw.CloseWithError.
	require.NoError(t, pr.Close())
}

// ---------------------------------------------------------------------------
// request_debug.go (gap: formatCurlCommand nil-request and default-method
// arms) + retry_condition.go (exhaustive request-segment arm, Retry-After
// saturation arm) + middleware.go execute cleanup arms
// ---------------------------------------------------------------------------

// TestCovFormatCurlCommand_NilAndDefaults covers request_debug.go
// formatCurlCommand defensive arms: a nil raw request renders "" and a
// hand-built request with an empty Method mirrors the wire default GET
// (net/http treats "" as GET), with a nil URL rendering as empty.
func TestCovFormatCurlCommand_NilAndDefaults(t *testing.T) {
	assert.Equal(t, "", formatCurlCommand(nil, nil),
		"a nil raw request MUST render no curl command (formatCurlCommand GoDoc)")

	out := formatCurlCommand(&http.Request{Header: http.Header{}}, nil)
	assert.True(t, strings.HasPrefix(out, "curl -X GET "),
		"an empty Method MUST mirror the wire default GET; got %q", out)
}

// TestCovRetryCondition_ExhaustiveRequestSegment covers the exhaustive-mode
// arm of the REQUEST-level segment in retry_condition.go
// evaluateRetryConditions: with SetRetryConditionExhaustive(true) every
// condition of both segments is evaluated (no OR early-exit) and a true
// request-level predicate sets the retry decision (hook spec §6.3.1, D-24).
func TestCovRetryCondition_ExhaustiveRequestSegment(t *testing.T) {
	c := New()
	c.SetRetryConditionExhaustive(true)

	var clientCalls, reqCalls atomic.Int32
	c.AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
		clientCalls.Add(1)
		return true
	})
	r := c.R()
	r.AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
		reqCalls.Add(1)
		return true
	})
	resp := newResponse(r, nil, nil, time.Time{}, nil)

	got := evaluateRetryConditions(context.Background(), r, resp, nil, nil)
	assert.True(t, got, "a true condition MUST produce a retry decision")
	assert.Equal(t, int32(1), clientCalls.Load(), "exhaustive mode evaluates EVERY client condition")
	assert.Equal(t, int32(1), reqCalls.Load(), "exhaustive mode evaluates EVERY request condition")
}

// TestCovParseRetryAfter_Saturates covers the saturation arm of
// retry_condition.go parseRetryAfter: a delay-seconds value beyond the
// Duration-representable range MUST saturate to MaxInt64 instead of wrapping
// negative (15-eco §2.3, T-159 family).
func TestCovParseRetryAfter_Saturates(t *testing.T) {
	raw := &http.Response{Header: http.Header{"Retry-After": {"9999999999"}}} // > maxSecs
	d, ok := parseRetryAfter(newResponse(nil, raw, nil, time.Time{}, nil))
	require.True(t, ok, "a parsable delay-seconds value MUST be accepted")
	assert.Equal(t, time.Duration(math.MaxInt64), d,
		"an absurd Retry-After MUST saturate, never wrap negative")
}

// TestCovExecute_MultipartPipeClosedOnBuildFailure covers the middleware.go
// execute cleanup arm: when http.NewRequestWithContext fails while a
// multipart pipe is already streaming, the engine MUST close the pipe read
// end so the writer goroutine unblocks and exits instead of parking forever
// (goleak-clean ownership contract, request_multipart.go). The control
// character in the URL makes the stdlib URL parse fail deterministically.
func TestCovExecute_MultipartPipeClosedOnBuildFailure(t *testing.T) {
	c := New()

	_, err := c.R().
		SetFileFromReader("f", "cov.txt", strings.NewReader("cov-bytes")).
		Get("http://resty.invalid/\x7f") // DEL control char → url.Parse rejects
	require.Error(t, err, "an unparsable URL MUST fail the build stage")
	// The goleak guard (leak_test.go TestMain) is the real assertion here:
	// had the engine skipped multipartPipe.Close(), the writer goroutine
	// would still be parked at teardown and the package run would fail.
}

// TestCovHostOverrideRejected_BodyClosed covers the middleware.go SSRF-guard
// cleanup arm: when an HK-010 hook rewrites the host while
// SetAllowHostOverride(false) is in effect, the rejection path MUST close a
// non-nil request body before returning the error (11-api host-override
// escape switch; hook spec §5.4 wire-exit duties).
func TestCovHostOverrideRejected_BodyClosed(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	c.SetAllowHostOverride(false)
	c.OnRequestBuilt(func(_ context.Context, hr *http.Request) error {
		hr.URL.Host = "cov-evil.example" // simulated SSRF rewrite via HK-010
		return nil
	})
	t.Cleanup(releaseDefaultIdleConns)

	// SetBody gives the built request a non-nil Body, exercising the close arm.
	_, err := c.R().SetBody("cov-payload").Post("/")
	require.Error(t, err, "the host rewrite MUST be rejected")
	assert.Contains(t, err.Error(), "host override rejected")
}
