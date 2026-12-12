package resty

// request_debug_test.go covers the Debug/Curl output cases T-176~T-178
// (14-testing §3.2.10), M3-09.
//
// Assertion SSOT (no expectations derived from the implementation):
//   - 13-observability §2.4 (Enabled() gate consulted before emitting;
//     parameters MUST NOT be constructed when the level is off)
//   - 13-observability §2.5 (sensitive headers replaced with "<redacted>")
//   - 13-observability §5.1 (curl output format: starts with curl, -X/-H/-d
//     elements, single-quoted arguments, 4096-byte body truncation marker)
//   - 13-observability §5.3 (SetDebug artifacts all at V(1); effective
//     debug = request OR client level; debug mode auto-enables curl output)
//   - 11-api-design §3.8 (SetDebug / EnableCurlOutput contracts)
//
// D-33 (Orchestrator ruling — registered per the task card in
// TestDebug_CurlOutput_SanitizesAuth): the redaction SSOT is 13-obs §2.5,
// which replaces the sensitive header value WHOLE with "<redacted>". The
// "Bearer [REDACTED]" literal in the 14-testing §3.2.10 table keeps the
// scheme prefix and is NOT adopted.

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dbgReleaseIdleConns sweeps the GLOBAL http.DefaultTransport idle pool so
// the package-level goleak guard (leak_test.go TestMain) sees no leftover
// net/http goroutines from stdlib/fallback transports after the debug tests
// (task rule: per-file helper prefix). P2-11 note: the dbgNewClient pool is
// the client's own private clone, released by newTestClient's
// t.Cleanup(c.Close).
func dbgReleaseIdleConns() {
	http.DefaultTransport.(*http.Transport).CloseIdleConnections()
}

// dbgLogEntry is one recorded logr Info call: the V-level, the message and
// the flattened key/value arguments.
type dbgLogEntry struct {
	level int
	msg   string
	kvs   []any
}

// rendered flattens the entry (message plus every kv token) into a single
// searchable string, so artifact assertions never depend on whether a piece
// of information travels as the message or as a structured field.
func (e dbgLogEntry) rendered() string {
	var b strings.Builder
	b.WriteString(e.msg)
	for _, kv := range e.kvs {
		b.WriteByte(' ')
		fmt.Fprintf(&b, "%v", kv)
	}
	return b.String()
}

// kvValue returns the value recorded for the given structured-field key.
func (e dbgLogEntry) kvValue(key string) (any, bool) {
	for i := 0; i+1 < len(e.kvs); i += 2 {
		if k, ok := e.kvs[i].(string); ok && k == key {
			return e.kvs[i+1], true
		}
	}
	return nil, false
}

// hasKVKey reports whether the entry carries the given structured-field key.
func (e dbgLogEntry) hasKVKey(key string) bool {
	_, ok := e.kvValue(key)
	return ok
}

// dbgLogSink is a recording logr.LogSink for the debug tests — the same
// minimal shape as middleware_test.go midLogSink, rebuilt under this file's
// dbg* prefix (task rule: no cross-file borrowing of private helpers).
// enabledFn decides which V-levels pass the Enabled gate; the zero sink
// disables every level. All counters are mutex-guarded: the sink is called
// from the request goroutine and read from the test goroutine.
type dbgLogSink struct {
	mu           sync.Mutex
	enabledFn    func(level int) bool
	entries      []dbgLogEntry
	errEntries   []dbgLogEntry
	errCalls     int
	enabledCalls int
}

// dbgEnableV01 enables V(0) and V(1) but keeps V(2) hook tracing out of the
// recordings: every debug artifact under test is V(1) (13-obs §5.3).
func dbgEnableV01(level int) bool { return level <= 1 }

// Init implements logr.LogSink.
func (s *dbgLogSink) Init(logr.RuntimeInfo) {}

// Enabled implements logr.LogSink and counts the gate consultations — the
// observable half of the §2.4 level-check-first rule asserted in T-178.
func (s *dbgLogSink) Enabled(level int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.enabledCalls++
	return s.enabledFn != nil && s.enabledFn(level)
}

// Info implements logr.LogSink and records the call verbatim.
func (s *dbgLogSink) Info(level int, msg string, kv ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, dbgLogEntry{
		level: level,
		msg:   msg,
		kvs:   append([]any(nil), kv...),
	})
}

// Error implements logr.LogSink and records the call verbatim (message plus
// kv, batch-C C5: the Error-line url field is redaction-asserted) alongside
// the historical counter; the debug success paths under test MUST never log
// at Error (13-obs §2.2: Error is reserved for unrecoverable failures).
func (s *dbgLogSink) Error(_ error, msg string, kv ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errCalls++
	s.errEntries = append(s.errEntries, dbgLogEntry{
		msg: msg,
		kvs: append([]any(nil), kv...),
	})
}

// WithValues implements logr.LogSink; the recording sink stays the single
// collection point.
func (s *dbgLogSink) WithValues(...any) logr.LogSink { return s }

// WithName implements logr.LogSink.
func (s *dbgLogSink) WithName(string) logr.LogSink { return s }

// infoEntries snapshots the recorded Info calls.
func (s *dbgLogSink) infoEntries() []dbgLogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]dbgLogEntry(nil), s.entries...)
}

// errorEntries snapshots the recorded Error calls (batch-C C5: the
// Error-line kv assertions inspect the url field through it).
func (s *dbgLogSink) errorEntries() []dbgLogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]dbgLogEntry(nil), s.errEntries...)
}

// counts snapshots the (info, error, enabled-gate) call counters.
func (s *dbgLogSink) counts() (info, errs, enabled int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries), s.errCalls, s.enabledCalls
}

// dbgFindCurl returns the recorded curl artifact: the entry whose message
// starts with "curl" (14-testing T-178: the output MUST begin with curl;
// 13-obs §5.1 routes it to the client logger at V(1)).
func dbgFindCurl(s *dbgLogSink) (string, bool) {
	for _, e := range s.infoEntries() {
		if strings.HasPrefix(e.msg, "curl") {
			return e.msg, true
		}
	}
	return "", false
}

// dbgNewClient builds a test client against srv with the recording sink
// injected through the public SetLogger API (M3-04) and registers the
// idle-connection cleanup for the goleak guard.
func dbgNewClient(t *testing.T, srv *httptest.Server, sink *dbgLogSink) *Client {
	t.Helper()
	c := newTestClient(t, srv)
	c.SetLogger(logr.New(sink))
	t.Cleanup(dbgReleaseIdleConns)
	return c
}

// TestDebug_OutputToLogger is T-176 (14-testing §3.2.10): with
// SetDebug(true) and a mock logger, the logger MUST receive a request
// summary and a response summary. Per 13-obs §5.3 both artifacts are V(1);
// the request summary carries method/url/body size under the §2.3 fixed
// field names and the response summary carries the status code, the
// response headers and the body digest (first 512 bytes — the small fixture
// body is far below the cap, so it MUST appear in full).
func TestDebug_OutputToLogger(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Dbg-Echo", "t176-value")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("t176-response-digest"))
	})
	sink := &dbgLogSink{enabledFn: dbgEnableV01}
	c := dbgNewClient(t, srv, sink)
	c.SetDebug(true)

	resp, err := c.R().Get("/dbg-t176")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	entries := sink.infoEntries()
	require.NotEmpty(t, entries, "debug mode MUST emit log artifacts")

	// Request summary (13-obs §5.3 row 1): method, URL and body size under
	// the §2.3 fixed field names, at V(1).
	var reqSummary *dbgLogEntry
	for i := range entries {
		if entries[i].hasKVKey("method") && entries[i].hasKVKey("url") {
			reqSummary = &entries[i]
			break
		}
	}
	require.NotNil(t, reqSummary, "V(1) request summary with method/url fields MUST be logged")
	assert.Equal(t, 1, reqSummary.level, "request summary is V(1) (13-obs §5.3)")
	methodVal, _ := reqSummary.kvValue("method")
	urlVal, _ := reqSummary.kvValue("url")
	assert.Equal(t, http.MethodGet, fmt.Sprintf("%v", methodVal))
	assert.Equal(t, srv.URL+"/dbg-t176", fmt.Sprintf("%v", urlVal),
		"the url field carries the full request URL (§2.3)")
	assert.True(t, reqSummary.hasKVKey("body_size"),
		"request summary carries the body size (§5.3)")

	// Response summary (13-obs §5.3 row 2): status code, response headers
	// and the body digest, at V(1). The search is rendering-agnostic: the
	// status may travel as text ("200 OK") or as a structured field.
	var respSummary *dbgLogEntry
	for i := range entries {
		r := entries[i].rendered()
		if strings.Contains(r, "200") && strings.Contains(r, "t176-response-digest") {
			respSummary = &entries[i]
			break
		}
	}
	require.NotNil(t, respSummary, "V(1) response summary with status and body digest MUST be logged")
	assert.Equal(t, 1, respSummary.level, "response summary is V(1) (13-obs §5.3)")
	assert.Contains(t, respSummary.rendered(), "X-Dbg-Echo",
		"response summary carries the response headers (§5.3)")
}

// TestDebug_CurlOutput_SanitizesAuth is T-177 (14-testing §3.2.10): the
// curl output MUST redact sensitive headers (Authorization and Cookie per
// 13-obs §2.5).
//
// D-33 (Orchestrator ruling — registered here per the task card): the
// sensitive header value is replaced WHOLE with "<redacted>" (13-obs §2.5,
// the redaction SSOT; see also the §5.1 example line
// "-H 'Authorization: <redacted>'"). The "Bearer [REDACTED]" literal in the
// 14-testing table keeps the scheme prefix and is NOT adopted. Redaction is
// display-only: the wire request MUST still carry the real credentials.
func TestDebug_CurlOutput_SanitizesAuth(t *testing.T) {
	var mu sync.Mutex
	var gotAuth, gotCookie string
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = r.Header.Get("Authorization")
		gotCookie = r.Header.Get("Cookie")
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	sink := &dbgLogSink{enabledFn: dbgEnableV01}
	c := dbgNewClient(t, srv, sink)

	resp, err := c.R().
		EnableCurlOutput().
		SetBearerAuthToken("t177-secret-token").
		SetHeader("Cookie", "sid=t177-session").
		Post("/t177")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	curlOut, ok := dbgFindCurl(sink)
	require.True(t, ok, "the curl artifact MUST reach the logger (13-obs §5.1)")

	// D-33: whole-value replacement with "<redacted>" — no scheme prefix
	// survives, and none of the secret values leak in any form.
	assert.Contains(t, curlOut, "Authorization: <redacted>")
	assert.Contains(t, curlOut, "Cookie: <redacted>")
	assert.NotContains(t, curlOut, "t177-secret-token")
	assert.NotContains(t, curlOut, "t177-session")
	assert.NotContains(t, curlOut, "[REDACTED]",
		"the 14-testing literal is superseded by D-33 (13-obs §2.5 SSOT)")

	// Display-only redaction: the server still receives the real headers.
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, "Bearer t177-secret-token", gotAuth)
	assert.Equal(t, "sid=t177-session", gotCookie)
}

// TestDebug_CurlOutput_FormatValid is T-178 (14-testing §3.2.10 plus the
// task-card expansion): the curl output MUST start with "curl" and carry
// the -X/-H/-d elements and the URL; a body over 4096 bytes MUST carry the
// truncation marker (13-obs §5.1); single quotes MUST be shell-escaped
// (§5.1); an effective debug switch (client OR request level) auto-enables
// the curl artifact (§5.3); and with the V(1) gate closed nothing may be
// logged — the §2.4 level-check-first rule (task-card option: zero log
// calls proven with a counting sink).
func TestDebug_CurlOutput_FormatValid(t *testing.T) {
	okHandler := func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}

	t.Run("Elements", func(t *testing.T) {
		srv := newTestServer(t, okHandler)
		sink := &dbgLogSink{enabledFn: dbgEnableV01}
		c := dbgNewClient(t, srv, sink)

		resp, err := c.R().
			EnableCurlOutput().
			SetHeader("X-T178", "v178").
			SetBody("t178-body").
			Post("/t178-format?q=1")
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode())

		curlOut, ok := dbgFindCurl(sink)
		require.True(t, ok, "the curl artifact MUST reach the logger")
		assert.True(t, strings.HasPrefix(curlOut, "curl"),
			"output MUST start with curl (14-testing T-178)")
		assert.Contains(t, curlOut, "-X POST", "method element (13-obs §5.1)")
		assert.Contains(t, curlOut, "'"+srv.URL+"/t178-format?q=1'",
			"URL element, single-quoted (§5.1)")
		assert.Contains(t, curlOut, "-H 'X-T178: v178'",
			"header element, single-quoted (§5.1)")
		assert.Contains(t, curlOut, "-d 't178-body'", "body element (§5.1)")
	})

	t.Run("BodyTruncatedOver4096", func(t *testing.T) {
		// 5000-byte body: "HEAD178" + filler + "TAIL178" — the head survives
		// the 4096-byte limit, the tail MUST NOT be rendered.
		body := "HEAD178" + strings.Repeat("x", 5000-len("HEAD178")-len("TAIL178")) + "TAIL178"
		require.Equal(t, 5000, len(body))

		srv := newTestServer(t, okHandler)
		sink := &dbgLogSink{enabledFn: dbgEnableV01}
		c := dbgNewClient(t, srv, sink)

		resp, err := c.R().EnableCurlOutput().SetBody(body).Post("/t178-trunc")
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode())

		curlOut, ok := dbgFindCurl(sink)
		require.True(t, ok)
		// 13-obs §5.1: bodies over 4096 bytes are truncated and annotated
		// with the "... (truncated, total N bytes)" marker.
		assert.Contains(t, curlOut, "(truncated, total 5000 bytes)", "truncation marker (§5.1)")
		assert.Contains(t, curlOut, "HEAD178", "the leading bytes survive the truncation")
		assert.NotContains(t, curlOut, "TAIL178", "bytes past the 4096 limit MUST NOT be rendered")
	})

	t.Run("ShellEscapesSingleQuotes", func(t *testing.T) {
		srv := newTestServer(t, okHandler)
		sink := &dbgLogSink{enabledFn: dbgEnableV01}
		c := dbgNewClient(t, srv, sink)

		resp, err := c.R().
			EnableCurlOutput().
			SetHeader("X-T178-Quote", "a'b").
			SetBody("it's t178").
			Post("/t178-quote")
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode())

		curlOut, ok := dbgFindCurl(sink)
		require.True(t, ok)
		// 13-obs §5.1: arguments are single-quoted, so an embedded single
		// quote MUST use the POSIX close-escape-reopen sequence '\'' — the
		// only shell-correct rendering inside a single-quoted argument.
		assert.Contains(t, curlOut, `a'\''b`, "header-value single quote is shell-escaped")
		assert.Contains(t, curlOut, `it'\''s t178`, "body single quote is shell-escaped")
	})

	t.Run("EffectiveDebug_ClientLevel_AutoCurl", func(t *testing.T) {
		srv := newTestServer(t, okHandler)
		sink := &dbgLogSink{enabledFn: dbgEnableV01}
		c := dbgNewClient(t, srv, sink)
		c.SetDebug(true) // EnableCurlOutput is deliberately NOT called

		resp, err := c.R().Get("/t178-eff-client")
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode())

		_, ok := dbgFindCurl(sink)
		assert.True(t, ok, "debug mode auto-enables the curl artifact (13-obs §5.3)")
	})

	t.Run("EffectiveDebug_RequestLevel_AutoCurl", func(t *testing.T) {
		srv := newTestServer(t, okHandler)
		sink := &dbgLogSink{enabledFn: dbgEnableV01}
		c := dbgNewClient(t, srv, sink) // client-level debug stays off

		resp, err := c.R().SetDebug(true).Get("/t178-eff-request")
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode())

		_, ok := dbgFindCurl(sink)
		assert.True(t, ok, "the request-level debug switch is effective on its own (13-obs §5.3)")
	})

	t.Run("V1GateClosed_NoLogCalls", func(t *testing.T) {
		srv := newTestServer(t, okHandler)
		sink := &dbgLogSink{} // enabledFn nil: Enabled returns false at every level
		c := dbgNewClient(t, srv, sink)
		c.SetDebug(true)

		resp, err := c.R().EnableCurlOutput().Get("/t178-off")
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode())

		// 13-obs §2.4 (task-card T-178 option 1): with the V(1) gate closed
		// the request MUST NOT produce any log call — no summary, no curl
		// artifact, nothing at Error either — while the gate itself MUST
		// have been consulted (the Enabled() check is the precondition of
		// the level-check-first rule).
		info, errs, enabled := sink.counts()
		assert.Equal(t, 0, info, "zero Info calls when the level gate is closed")
		assert.Equal(t, 0, errs, "zero Error calls on a successful debug request")
		assert.Greater(t, enabled, 0, "the Enabled() gate MUST be consulted before emitting (§2.4)")
	})
}

// dbgCurlDPayload extracts the single-quoted -d argument (the last element)
// from a rendered curl command for byte-level assertions.
func dbgCurlDPayload(t *testing.T, curlOut string) string {
	t.Helper()
	idx := strings.LastIndex(curlOut, "-d '")
	require.GreaterOrEqual(t, idx, 0, "the curl output MUST carry a -d element")
	payload := curlOut[idx+len("-d '"):]
	require.True(t, strings.HasSuffix(payload, "'"))
	return payload[:len(payload)-1]
}

// TestCurlTruncateAtRuneBoundary is the P2-7 unit pin: the byte cut backs off
// to the nearest UTF-8 rune boundary (at most utf8.UTFMax steps), so the
// rendered truncation never ends with half a multi-byte character; ASCII
// bodies cut exactly at the limit, and invalid UTF-8 stops the bounded
// backoff early instead of scanning the whole body.
func TestCurlTruncateAtRuneBoundary(t *testing.T) {
	ascii := []byte(strings.Repeat("x", 5000))
	assert.Equal(t, 4096, curlTruncateAtRuneBoundary(ascii, 4096),
		"an ASCII body cuts exactly at the limit")

	// A 3-byte rune straddling the limit (bytes 4094..4096): the cut backs
	// off to 4094 so the rune is dropped whole.
	straddle3 := []byte(strings.Repeat("a", 4094) + "漢tail")
	assert.Equal(t, 4094, curlTruncateAtRuneBoundary(straddle3, 4096))

	// A 4-byte rune straddling the limit (bytes 4094..4097).
	straddle4 := []byte(strings.Repeat("a", 4094) + "𝄞tail")
	assert.Equal(t, 4094, curlTruncateAtRuneBoundary(straddle4, 4096))

	// Invalid UTF-8: a continuation-byte run longer than UTFMax stops the
	// bounded backoff at limit-4 (P2-7: never scan the whole body).
	invalid := []byte(strings.Repeat("a", 4090) + strings.Repeat("\x80", 20))
	assert.Equal(t, 4092, curlTruncateAtRuneBoundary(invalid, 4096))
}

// TestDebug_CurlBodyTruncatedOnRuneBoundary is the P2-7 end-to-end pin: a
// body whose 4096-byte limit lands inside a multi-byte rune renders a
// valid-UTF-8 payload with no replacement character and no half rune — while
// the byte slice is taken BEFORE the string conversion (no full-size second
// copy of the body).
func TestDebug_CurlBodyTruncatedOnRuneBoundary(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	sink := &dbgLogSink{enabledFn: dbgEnableV01}
	c := dbgNewClient(t, srv, sink)

	body := strings.Repeat("a", 4094) + "漢字" + strings.Repeat("b", 100)
	resp, err := c.R().EnableCurlOutput().SetBody(body).Post("/p27-rune")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	curlOut, ok := dbgFindCurl(sink)
	require.True(t, ok, "the curl artifact MUST reach the logger (13-obs §5.1)")
	assert.Contains(t, curlOut, "(truncated, total "+strconv.Itoa(len(body))+" bytes)",
		"the truncation marker reports the FULL body size (§5.1)")

	rendered := dbgCurlDPayload(t, curlOut)
	payload, marker, found := strings.Cut(rendered, "... (truncated")
	require.True(t, found, "the -d argument carries the truncation marker")
	assert.True(t, strings.HasPrefix(marker, ", total "+strconv.Itoa(len(body))+" bytes)"))
	assert.True(t, utf8.ValidString(payload),
		"the truncated payload MUST be valid UTF-8 — no half character (P2-7)")
	assert.NotContains(t, payload, "�", "no replacement rune in the output")
	assert.NotContains(t, payload, "漢", "the rune straddling the limit is dropped whole")
	assert.Equal(t, 4094, len(payload), "the cut backed off to the rune boundary")
}

// TestDebug_CurlOutput_SanitizesQuery is the spec-review P2-10 pin (13-obs
// §2.5 SHOULD): query parameters whose key contains token/key/secret
// (case-insensitive substring) render with their VALUE replaced by "***" in
// the curl output; non-sensitive pairs keep their original bytes, and the
// redaction is display-only — the wire request carries the real values.
func TestDebug_CurlOutput_SanitizesQuery(t *testing.T) {
	var mu sync.Mutex
	gotQuery := ""
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotQuery = r.URL.RawQuery
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	sink := &dbgLogSink{enabledFn: dbgEnableV01}
	c := dbgNewClient(t, srv, sink)

	resp, err := c.R().EnableCurlOutput().
		SetQueryParam("access_token", "tok-secret-1").
		SetQueryParam("api_key", "key-secret-2").
		SetQueryParam("client_secret", "sec-3").
		SetQueryParam("page", "42").
		Get("/q")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	curlOut, ok := dbgFindCurl(sink)
	require.True(t, ok, "the curl artifact MUST reach the logger (13-obs §5.1)")
	assert.Contains(t, curlOut, "access_token=***", "token fragment masked (§2.5)")
	assert.Contains(t, curlOut, "api_key=***", "key fragment masked (§2.5)")
	assert.Contains(t, curlOut, "client_secret=***", "secret fragment masked (§2.5)")
	assert.Contains(t, curlOut, "page=42", "non-sensitive pairs render verbatim")
	assert.NotContains(t, curlOut, "tok-secret-1", "no sensitive value leaks")
	assert.NotContains(t, curlOut, "key-secret-2")
	assert.NotContains(t, curlOut, "sec-3")

	// Display-only redaction: the server still receives the real query.
	mu.Lock()
	defer mu.Unlock()
	assert.Contains(t, gotQuery, "access_token=tok-secret-1")
	assert.Contains(t, gotQuery, "api_key=key-secret-2")
	assert.Contains(t, gotQuery, "client_secret=sec-3")
}

// TestRedactQueryValues covers the pair-scanning redaction helper of the curl
// query sanitization (13-obs §2.5): untouched pairs keep their ORIGINAL
// bytes (no re-sort, no re-encode), keys match case-insensitively as
// substrings, percent-encoded keys are unescaped for matching but keep their
// raw form in the output, and value-less pairs are left alone.
func TestRedactQueryValues(t *testing.T) {
	assert.Equal(t, "a=1&b=2", redactQueryValues("a=1&b=2"), "no sensitive key: byte-identical")
	assert.Equal(t, "token=***", redactQueryValues("token=abc"))
	assert.Equal(t, "TOKEN=***", redactQueryValues("TOKEN=abc"), "case-insensitive match")
	assert.Equal(t, "a=1&my_KEY=***&b=2", redactQueryValues("a=1&my_KEY=s3cr3t&b=2"),
		"substring match, original pair order and bytes preserved")
	assert.Equal(t, "flag", redactQueryValues("flag"), "a value-less pair carries nothing to mask")
	assert.Equal(t, "token=***", redactQueryValues("token="), "an empty sensitive value is still masked")
	assert.Equal(t, "to%6Ben=***", redactQueryValues("to%6Ben=abc"),
		"an encoded key is unescaped for matching but keeps its raw bytes in the output")
	assert.Equal(t, "%zz=1", redactQueryValues("%zz=1"), "an unparsable key falls back to raw matching")
	assert.Equal(t, "monkey=***", redactQueryValues("monkey=m1"),
		"substring semantics per 13-obs §2.5: 'key' inside 'monkey' matches")
}

// TestCurlRedactURL pins the URL-level rendering: only RawQuery is touched,
// the caller's *url.URL is never mutated, and a sensitive-value match keeps
// scheme/path/fragment byte-identical.
func TestCurlRedactURL(t *testing.T) {
	u, err := url.Parse("https://api.example.com/v1/users?token=s3cr3t&page=2#frag")
	require.NoError(t, err)

	out := curlRedactURL(u)
	assert.Equal(t, "https://api.example.com/v1/users?token=***&page=2#frag", out)
	assert.Equal(t, "token=s3cr3t&page=2", u.RawQuery,
		"the request URL MUST NOT be mutated — redaction is display-only (D-33 style)")

	// No query: rendered verbatim.
	u2, err := url.Parse("https://api.example.com/v1/users")
	require.NoError(t, err)
	assert.Equal(t, u2.String(), curlRedactURL(u2))

	// Query without sensitive keys: rendered verbatim (no re-encoding).
	u3, err := url.Parse("https://api.example.com/x?b=2&a=1")
	require.NoError(t, err)
	assert.Equal(t, "https://api.example.com/x?b=2&a=1", curlRedactURL(u3),
		"non-sensitive queries keep their original order and encoding")

	// batch-C C5: userinfo credentials are masked whole, composing with the
	// query redaction; the request URL is never mutated (display-only).
	u4, err := url.Parse("https://user:pass@api.example.com/x?token=s3cr3t&page=2")
	require.NoError(t, err)
	assert.Equal(t, "https://<redacted>:<redacted>@api.example.com/x?token=***&page=2", curlRedactURL(u4),
		"userinfo and sensitive-query redaction compose (13-obs §2.5)")
	assert.Equal(t, "user:pass", u4.User.String(),
		"the request URL MUST NOT be mutated — redaction is display-only (D-33 style)")

	// Userinfo without a query: the empty-RawQuery arm masks it as well.
	u5, err := url.Parse("https://user:pass@api.example.com/x")
	require.NoError(t, err)
	assert.Equal(t, "https://<redacted>:<redacted>@api.example.com/x", curlRedactURL(u5))
}

// TestRedactedURLString pins the batch-C C5 userinfo renderer (13-obs §2.5
// whole-value caliber): the placeholder pair renders LITERALLY — routing it
// through url.UserPassword would percent-escape the angle brackets
// ("%3Credacted%3E") and break the "<redacted>" contract — the rest of the
// URL stays byte-identical, a userinfo-free URL renders exactly like
// (*url.URL).String(), and the caller's *url.URL is never mutated.
func TestRedactedURLString(t *testing.T) {
	u, err := url.Parse("https://user:pass@api.example.com/v1/users?page=2#frag")
	require.NoError(t, err)
	assert.Equal(t, "https://<redacted>:<redacted>@api.example.com/v1/users?page=2#frag",
		redactedURLString(u), "the whole userinfo pair is replaced; query and fragment survive verbatim")
	assert.Equal(t, "user:pass", u.User.String(), "display-only: the source URL is never mutated")

	// A username without a password is masked with the same whole-value pair.
	u2, err := url.Parse("http://user@host/p")
	require.NoError(t, err)
	assert.Equal(t, "http://<redacted>:<redacted>@host/p", redactedURLString(u2))

	// No userinfo: byte-identical to (*url.URL).String() (zero-change).
	u3, err := url.Parse("http://host/p?q=1#f")
	require.NoError(t, err)
	assert.Equal(t, u3.String(), redactedURLString(u3))
}

// TestDebug_UserinfoRedacted is the batch-C C5 end-to-end pin (13-obs §2.5):
// URL userinfo credentials MUST NOT reach any log artifact — the V(1) request
// summary, the V(1) completion line, the copy-paste curl command or the
// final-failure Error line. Before the fix the header/query redaction left
// userinfo as a bypass: "http://user:pass@host" rendered verbatim (ERC
// arch-audit probe). The caliber is the whole-value "<redacted>" pair of
// §2.5, rendered literally (see TestRedactedURLString).
func TestDebug_UserinfoRedacted(t *testing.T) {
	userinfoBase := func(srvURL string) string {
		return strings.Replace(srvURL, "http://", "http://c5user:c5pass@", 1)
	}

	t.Run("V(1) summary and curl artifact", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		sink := &dbgLogSink{enabledFn: dbgEnableV01}
		c := New().SetBaseURL(userinfoBase(srv.URL))
		c.SetLogger(logr.New(sink))
		c.SetDebug(true)
		t.Cleanup(func() { c.Close(); dbgReleaseIdleConns() })

		resp, err := c.R().Get("/c5-userinfo")
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode())

		// Every url-carrying V(1) line (the debug request summary AND the
		// "request completed" line) masks the credentials whole.
		entries := sink.infoEntries()
		sawURL := 0
		for i := range entries {
			if v, ok := entries[i].kvValue("url"); ok {
				sawURL++
				s := fmt.Sprintf("%v", v)
				assert.Contains(t, s, "<redacted>:<redacted>@", "whole-value userinfo redaction (§2.5)")
				assert.NotContains(t, s, "c5pass", "the password MUST NOT reach the log")
				assert.NotContains(t, s, "c5user", "the username MUST NOT reach the log either (whole-value caliber)")
			}
		}
		assert.GreaterOrEqual(t, sawURL, 2,
			"the request summary and the completion line both carry the url field (13-obs §2.2/§2.3)")

		curlOut, ok := dbgFindCurl(sink)
		require.True(t, ok, "debug mode auto-enables the curl artifact (§5.3)")
		assert.Contains(t, curlOut, "'http://<redacted>:<redacted>@",
			"the copy-paste curl command masks userinfo (13-obs §2.5)")
		assert.NotContains(t, curlOut, "c5pass")
		assert.NotContains(t, curlOut, "c5user")
		assert.NotContains(t, curlOut, "%3C", "the placeholder renders literally, not percent-escaped")
	})

	t.Run("Error line", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		})
		sink := &dbgLogSink{enabledFn: dbgEnableV01}
		c := New().SetBaseURL(userinfoBase(srv.URL)).SetErrorOnNon2xx(true)
		c.SetLogger(logr.New(sink))
		t.Cleanup(func() { c.Close(); dbgReleaseIdleConns() })

		_, err := c.R().Get("/c5-err")
		require.Error(t, err, "errorOnNon2xx turns the 404 into the final failure")

		errEntries := sink.errorEntries()
		require.Len(t, errEntries, 1, "the final failure logs exactly one Error line (M3-05)")
		v, ok := errEntries[0].kvValue("url")
		require.True(t, ok, "the Error line carries the url field (13-obs §2.3)")
		s := fmt.Sprintf("%v", v)
		assert.Contains(t, s, "<redacted>:<redacted>@", "whole-value userinfo redaction (§2.5)")
		assert.NotContains(t, s, "c5pass", "the password MUST NOT reach the Error line")
	})
}
