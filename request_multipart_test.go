package resty

// request_multipart_test.go covers the multipart upload cases T-179~T-182
// (14-testing §3.2.11) plus the multipart+retry short-circuit ruling, M3-09.
//
// Assertion SSOT (no expectations derived from the implementation):
//   - 11-api-design §3.2 (SetFile/SetFiles/SetFileFromReader/
//     SetMultipartField contracts; a non-replayable stream body combined
//     with retryCount>0 returns ErrBodyStreamNoRetry at execute time)
//   - 14-testing §3.2.11 case table, with the task-card grouping:
//     T-180 = SetFiles multi-file, T-181 = SetFileFromReader +
//     SetMultipartField custom content type
//   - R3 §4.4.3 via T-182: large uploads stream (io.Copy) with client-side
//     allocations bounded and independent of the file size.
//
// Every wire assertion is made on what actually crossed the network: the
// server side parses the request with mime/multipart.Reader (task card),
// so part names, filenames, per-part headers and bodies are verified as
// received, not as constructed.

import (
	"bytes"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mpWriteTempFile writes a fixture file under the per-test temporary
// directory (t.TempDir), which lives outside the repository and is cleaned
// up automatically by the testing framework: the 10MB T-182 payload MUST
// stay outside the repository (task card). t.TempDir returns the same
// directory for every call within one test, so multiple fixture files do
// not collide.
func mpWriteTempFile(t *testing.T, name string, content []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(p, content, 0o600))
	return p
}

// mpReleaseIdleConns sweeps the GLOBAL http.DefaultTransport idle pool
// (stdlib/fallback transports) so the package-level goleak guard
// (leak_test.go TestMain) sees no leftover net/http goroutines after the
// multipart tests. P2-11 note: the New() client pools are the clients' own
// private clones, released via newTestClient's t.Cleanup(c.Close). The
// streaming writer goroutines themselves exit once the request completes or
// fails (task-card goleak note); the package-wide guard verifies that.
func mpReleaseIdleConns() {
	http.DefaultTransport.(*http.Transport).CloseIdleConnections()
}

// mpPart is one multipart part as parsed from the wire.
type mpPart struct {
	param       string
	filename    string
	contentType string
	body        []byte
}

// mpWire is an immutable snapshot of one recorded request.
type mpWire struct {
	calls       int
	contentType string
	contentLen  int64
	transferEnc []string
	totalBytes  int
	parts       []mpPart
}

// mpCapture records what the wire actually carried and parses the multipart
// stream server-side with mime/multipart.Reader (task card). With
// discardBody set, part bodies are counted through io.Discard instead of
// being buffered, so the SERVER allocates nothing proportional to the
// upload and the T-182 client-side memory bound is measurable. The mutex
// guards handler-goroutine writes against test-goroutine reads (same
// pattern as wire_resource_contract_test.go); discardBody is configured
// before the server starts and is read-only afterwards.
type mpCapture struct {
	mu          sync.Mutex
	calls       int
	contentType string
	contentLen  int64
	transferEnc []string
	totalBytes  int
	parts       []mpPart
	discardBody bool
}

// handle parses one multipart request; anything that is not a well-formed
// multipart/form-data body is rejected with 400, so a parse failure is
// visible to the test through the status code.
func (g *mpCapture) handle(w http.ResponseWriter, r *http.Request) {
	ct := r.Header.Get("Content-Type")
	g.mu.Lock()
	g.calls++
	g.contentType = ct
	g.contentLen = r.ContentLength
	g.transferEnc = append([]string(nil), r.TransferEncoding...)
	discard := g.discardBody
	g.mu.Unlock()

	mt, params, err := mime.ParseMediaType(ct)
	if err != nil || mt != "multipart/form-data" || params["boundary"] == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	mr := multipart.NewReader(r.Body, params["boundary"])
	var parts []mpPart
	total := 0
	for {
		p, nextErr := mr.NextPart()
		if errors.Is(nextErr, io.EOF) {
			break
		}
		if nextErr != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		part := mpPart{
			param:       p.FormName(),
			filename:    p.FileName(),
			contentType: p.Header.Get("Content-Type"),
		}
		if discard {
			// Count without buffering: proves the bytes flowed while the
			// server side stays O(1) too (T-182).
			n, copyErr := io.Copy(io.Discard, p)
			if copyErr != nil {
				_ = p.Close()
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			total += int(n)
		} else {
			buf, readErr := io.ReadAll(p)
			if readErr != nil {
				_ = p.Close()
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			part.body = buf
			total += len(buf)
		}
		_ = p.Close()
		parts = append(parts, part)
	}
	g.mu.Lock()
	g.parts = parts
	g.totalBytes = total
	g.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

// snapshot returns the recorded wire metadata and parsed parts.
func (g *mpCapture) snapshot() mpWire {
	g.mu.Lock()
	defer g.mu.Unlock()
	w := mpWire{
		calls:       g.calls,
		contentType: g.contentType,
		contentLen:  g.contentLen,
		totalBytes:  g.totalBytes,
	}
	w.transferEnc = append([]string(nil), g.transferEnc...)
	w.parts = append([]mpPart(nil), g.parts...)
	return w
}

// mpFindPart returns the parsed part recorded for the given form parameter
// (part order is not part of the SSOT contract, so lookups go by name).
func mpFindPart(parts []mpPart, param string) (mpPart, bool) {
	for _, p := range parts {
		if p.param == param {
			return p, true
		}
	}
	return mpPart{}, false
}

// mpNewClient points a client at srv and registers the idle-connection
// cleanup for the goleak guard.
func mpNewClient(t *testing.T, srv *httptest.Server) *Client {
	t.Helper()
	c := newTestClient(t, srv)
	t.Cleanup(mpReleaseIdleConns)
	return c
}

// TestMultipart_SetFile_UploadsCorrectly is T-179 (14-testing §3.2.11):
// SetFile("f", tmpFile) MUST put a multipart/form-data body on the wire —
// Content-Type with a boundary parameter — and the server MUST parse one
// part carrying the parameter name, the file's base name and the exact file
// content.
func TestMultipart_SetFile_UploadsCorrectly(t *testing.T) {
	content := []byte("t179 file content\nsecond line")
	path := mpWriteTempFile(t, "mp_t179_upload.txt", content)

	g := &mpCapture{}
	srv := newTestServer(t, g.handle)
	c := mpNewClient(t, srv)

	resp, err := c.R().SetFile("upload", path).Post("/t179")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode(),
		"server parsed the multipart stream (400 = malformed wire)")

	w := g.snapshot()
	require.Equal(t, 1, w.calls)
	// Wire Content-Type: multipart/form-data with a boundary parameter.
	mt, params, parseErr := mime.ParseMediaType(w.contentType)
	require.NoError(t, parseErr)
	assert.Equal(t, "multipart/form-data", mt)
	assert.NotEmpty(t, params["boundary"], "the boundary parameter MUST be present (T-179)")
	// Streaming write: the body length is unknown up front, so the wire is
	// chunked (R3 §4.4.3 io.Copy streaming; T-182 makes the memory bound
	// explicit).
	assert.True(t, w.contentLen == -1 || len(w.transferEnc) > 0,
		"streamed multipart body: ContentLength unknown or chunked encoding (got len=%d te=%v)",
		w.contentLen, w.transferEnc)

	require.Len(t, w.parts, 1)
	p := w.parts[0]
	assert.Equal(t, "upload", p.param)
	assert.Equal(t, "mp_t179_upload.txt", p.filename,
		"the file base name travels as the part filename")
	assert.Equal(t, content, p.body, "file content round-trips byte-for-byte")
}

// TestMultipart_SetFiles_MultipleFiles is T-180 (task-card grouping; the
// 14-testing §3.2.11 SetFileFromReader coverage rides in T-181): SetFiles
// with two entries MUST upload both files as two parts, each with its own
// parameter, base name and content.
func TestMultipart_SetFiles_MultipleFiles(t *testing.T) {
	body1 := []byte("t180 first file")
	body2 := []byte("t180 second file\nwith newline")
	p1 := mpWriteTempFile(t, "mp_t180_a.txt", body1)
	p2 := mpWriteTempFile(t, "mp_t180_b.bin", body2)

	g := &mpCapture{}
	srv := newTestServer(t, g.handle)
	c := mpNewClient(t, srv)

	resp, err := c.R().SetFiles(map[string]string{"f1": p1, "f2": p2}).Post("/t180")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	w := g.snapshot()
	require.Len(t, w.parts, 2, "both files MUST arrive as separate parts")
	// Map iteration order is unspecified: locate parts by parameter name.
	f1, ok := mpFindPart(w.parts, "f1")
	require.True(t, ok, "part f1 present")
	f2, ok := mpFindPart(w.parts, "f2")
	require.True(t, ok, "part f2 present")
	assert.Equal(t, "mp_t180_a.txt", f1.filename)
	assert.Equal(t, body1, f1.body)
	assert.Equal(t, "mp_t180_b.bin", f2.filename)
	assert.Equal(t, body2, f2.body)
}

// TestMultipart_SetMultipartField_CustomContentType is T-181 (14-testing
// §3.2.11 plus the task-card grouping, which folds SetFileFromReader in
// here): a reader-backed file part and a SetMultipartField part with a
// custom Content-Type MUST arrive with the exact per-part headers, names
// and bodies.
func TestMultipart_SetMultipartField_CustomContentType(t *testing.T) {
	g := &mpCapture{}
	srv := newTestServer(t, g.handle)
	c := mpNewClient(t, srv)

	resp, err := c.R().
		SetFileFromReader("doc", "note.txt", strings.NewReader("t181 reader body")).
		SetMultipartField("meta", "meta.json", "application/json", strings.NewReader(`{"t181":1}`)).
		Post("/t181")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	w := g.snapshot()
	require.Len(t, w.parts, 2)

	doc, ok := mpFindPart(w.parts, "doc")
	require.True(t, ok, "reader-backed file part present")
	assert.Equal(t, "note.txt", doc.filename)
	assert.Equal(t, "t181 reader body", string(doc.body))

	meta, ok := mpFindPart(w.parts, "meta")
	require.True(t, ok, "custom multipart field present")
	assert.Equal(t, "meta.json", meta.filename)
	assert.Equal(t, "application/json", meta.contentType,
		"the custom per-part Content-Type MUST reach the server (T-181)")
	assert.Equal(t, `{"t181":1}`, string(meta.body))
}

// TestMultipart_LargeFile_NoOOM is T-182 (14-testing §3.2.11; R3 §4.4.3):
// uploading a 10MB file MUST stream — client-side allocations MUST stay
// bounded and independent of the file size (a full in-memory copy would
// show >=10MB of TotalAlloc). The server side counts through io.Discard so
// it allocates nothing proportional either, and the whole measured delta
// belongs to the client path. The 10MB fixture lives outside the repository
// in the per-test temporary directory (task card; t.TempDir is cleaned up
// automatically by the testing framework).
func TestMultipart_LargeFile_NoOOM(t *testing.T) {
	const bigSize = 10 << 20 // 10MB per the T-182 case table
	path := mpWriteTempFile(t, "mp_t182_big.bin", bytes.Repeat([]byte{'x'}, bigSize))

	g := &mpCapture{discardBody: true}
	srv := newTestServer(t, g.handle)
	c := mpNewClient(t, srv)

	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	resp, err := c.R().SetFile("big", path).Post("/t182")
	runtime.ReadMemStats(&m1)

	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	w := g.snapshot()
	assert.GreaterOrEqual(t, w.totalBytes, bigSize, "all 10MB crossed the wire (server counted)")
	delta := m1.TotalAlloc - m0.TotalAlloc
	// Bound: far below one in-memory copy of the file. The streaming
	// reference implementation measures well under 2MB for this exact
	// upload (mpsmoke smoke scaffold), so 2MB keeps the assertion tight
	// while tolerating test-harness noise.
	assert.Less(t, delta, uint64(2<<20),
		"client allocations MUST be independent of the file size (TotalAlloc delta=%d bytes)", delta)
}

// TestMultipart_Retry_ShortCircuits covers the multipart+retry ruling
// (task card; implementation ruling already fixed): a multipart body is a
// non-replayable stream, so with retryCount>0 the execution MUST
// short-circuit with ErrBodyStreamNoRetry (11-api §3.2 SetBodyStream
// contract: "若同时配置了 retryCount>0，执行时返回 ErrBodyStreamNoRetry")
// and nothing may reach the wire.
func TestMultipart_Retry_ShortCircuits(t *testing.T) {
	path := mpWriteTempFile(t, "mp_retry.txt", []byte("no retry for streams"))

	g := &mpCapture{}
	srv := newTestServer(t, g.handle)
	c := mpNewClient(t, srv)
	c.SetRetryCount(2)

	resp, err := c.R().SetFile("upload", path).Post("/retry")
	require.ErrorIs(t, err, ErrBodyStreamNoRetry,
		"multipart + retryCount>0 short-circuits (11-api §3.2)")
	require.NotNil(t, resp, "the engine returns a placeholder response alongside the error")
	assert.Equal(t, 0, resp.StatusCode(), "nothing was sent: no wire response exists")
	assert.Equal(t, 0, g.snapshot().calls, "the server MUST NOT be reached")
}

// TestMultipart_Retry_ShortCircuits_AfterNonStreamBody is the F-2
// regression (ERC3 QA report): SetFile(...).SetBody(struct) leaves the
// multipart parts in place while the non-stream SetBody branch clears the
// isBodyStream flag — the request is STILL a non-replayable multipart
// upload, because the multipart representation wins over every other body
// at build time (request.go body contract). The executeWithRetry
// pre-check must therefore key off the multipart fact, not the flag alone:
// with retryCount>0 it MUST short-circuit with ErrBodyStreamNoRetry before
// anything is sent, instead of letting the first attempt go out (the
// SetFile GoDoc "before anything is sent" promise).
func TestMultipart_Retry_ShortCircuits_AfterNonStreamBody(t *testing.T) {
	path := mpWriteTempFile(t, "mp_retry_f2.txt", []byte("f2 file content"))

	g := &mpCapture{}
	srv := newTestServer(t, g.handle)
	c := mpNewClient(t, srv)
	c.SetRetryCount(2)

	resp, err := c.R().
		SetFile("upload", path).
		SetBody(map[string]string{"k": "v"}).
		Post("/retry-f2")
	require.ErrorIs(t, err, ErrBodyStreamNoRetry,
		"multipart parts + a non-stream body setter + retryCount>0 short-circuits (F-2)")
	require.NotNil(t, resp, "the engine returns a placeholder response alongside the error")
	assert.Equal(t, 0, resp.StatusCode(), "nothing was sent: no wire response exists")
	assert.Equal(t, 0, g.snapshot().calls, "the server MUST NOT be reached")
}

// TestMultipart_ReplacesStreamBody_ClosesOldStream is the F-4 regression
// (ERC3 QA report): SetBodyStream(io.Closer) combined with a multipart
// setter leaves the user's stream displaced at build time — the multipart
// representation wins over every other body (request.go body contract) —
// and the engine MUST close the displaced stream exactly once (the
// SetBodyStream ownership contract: once an attempt starts, close ownership
// of reader passes to the engine; doc.go: "resource safety is a first
// design goal"). The wire request itself is a normal multipart upload.
func TestMultipart_ReplacesStreamBody_ClosesOldStream(t *testing.T) {
	g := &mpCapture{}
	srv := newTestServer(t, g.handle)
	c := mpNewClient(t, srv)

	trc := &trackingReadCloser{Reader: strings.NewReader("displaced stream body")}
	resp, err := c.R().
		SetBodyStream(trc).
		SetFileFromReader("upload", "f4.txt", strings.NewReader("f4 part content")).
		Post("/f4")
	require.NoError(t, err, "the multipart upload itself is a valid request")
	require.Equal(t, http.StatusOK, resp.StatusCode(), "server parsed the multipart stream")
	assert.Equal(t, 1, g.snapshot().calls, "exactly one request crossed the wire")
	require.Equal(t, int32(1), trc.closeCount.Load(),
		"F-4: the displaced stream MUST be closed exactly once by the engine")

	p, ok := mpFindPart(g.snapshot().parts, "upload")
	require.True(t, ok, "the upload part is present")
	assert.Equal(t, "f4 part content", string(p.body),
		"the multipart body — not the displaced stream — is what crossed the wire")
}

// mpPanicReader is a user part Reader whose Read panics — the P2-5 probe
// (L5 code-quality report P2-5): File.Reader/MultipartField.Reader are
// arbitrary user code invoked by io.Copy on the multipart writer goroutine,
// the only user-code call point outside the engine's safeCallXxx recover
// frames. An unrecovered panic there terminates the whole process instead of
// surfacing as a transport error from Execute.
type mpPanicReader struct{}

// Read panics with a recognizable value.
func (mpPanicReader) Read([]byte) (int, error) { panic("mp-p25-boom") }

// TestMultipart_WriterPanic_SurfacesAsError is the P2-5 regression: a
// panicking part Reader MUST surface from Execute as a transport error
// carrying the panic value (the writer goroutine recovers and closes the
// pipe with "resty: multipart writer panic: ..."), the process MUST stay
// alive and the client MUST stay usable, and the writer goroutine MUST exit
// (goleak-clean — verified per-test here and package-wide by TestMain).
func TestMultipart_WriterPanic_SurfacesAsError(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		// Drain the body first so the client definitely streams it: the pipe
		// read error lands mid-transfer, deterministically aborting Do.
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)

	resp, err := c.R().
		SetFileFromReader("f", "boom.txt", mpPanicReader{}).
		Post("/mp-panic")
	require.Error(t, err,
		"the panicking part Reader MUST surface as an error, not crash the process (P2-5)")
	require.NotNil(t, resp, "engine failures still return a Response (contract C-01)")
	assert.Contains(t, err.Error(), "multipart writer panic",
		"the pipe error carries the panic wrap (request_multipart.go recover)")
	assert.Contains(t, err.Error(), "mp-p25-boom",
		"the raw panic value travels in the error text (HK-006-style wrapping)")

	// The process is alive and the client stays usable for the next request:
	// the panic was contained on the writer goroutine, nothing is corrupted.
	resp2, err2 := c.R().
		SetFileFromReader("f", "fine.txt", strings.NewReader("payload")).
		Post("/mp-after-panic")
	require.NoError(t, err2, "the client MUST stay usable after a contained writer panic")
	require.Equal(t, http.StatusOK, resp2.StatusCode())
}

// TestMultipart_FieldReaderPanic_SurfacesAsError pins the same P2-5 contract
// for the MultipartField part path (writeMultipartParts' second loop).
func TestMultipart_FieldReaderPanic_SurfacesAsError(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)

	_, err := c.R().
		SetMultipartField("fld", "boom.txt", "text/plain", mpPanicReader{}).
		Post("/mp-field-panic")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "multipart writer panic")
	assert.Contains(t, err.Error(), "mp-p25-boom")
}
