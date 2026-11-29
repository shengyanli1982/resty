package resty

// Orchestration-engine tests for middleware.go (M1 scope).
//
// SSOT: docs/design/10-architecture.md §7 (data-flow ordering),
// docs/design/12-performance-resource-safety.md §3 (single-point body
// buffering + close) and §6.2 rule 9 (Content-Length preallocation),
// docs/design/14-testing-strategy.md §3.2/§4. Assertions are derived from the
// design documents, never reverse-engineered from the implementation.
//
// Helpers in this file carry the mid* prefix and are confined here so the
// parallel same-package test waves never collide (C-12).

import (
	"bytes"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// midRecorder records ordered pipeline events plus the facts of the built
// *http.Request captured at RoundTrip time, so the orchestration order can be
// asserted after execute returns.
type midRecorder struct {
	mu     sync.Mutex
	events []string

	gotMethod string
	gotURL    string
	gotCT     string
	gotBody   string
}

// record appends a pipeline event under the mutex (safe under -race).
func (r *midRecorder) record(event string) {
	r.mu.Lock()
	r.events = append(r.events, event)
	r.mu.Unlock()
}

// captureRequest stores the built-request facts observed by the RoundTripper.
func (r *midRecorder) captureRequest(req *http.Request, body string) {
	r.mu.Lock()
	r.gotMethod = req.Method
	r.gotURL = req.URL.String()
	r.gotCT = req.Header.Get("Content-Type")
	r.gotBody = body
	r.mu.Unlock()
}

// snapshot returns a copy of the recorded event order.
func (r *midRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

// midRecordingBody is the response body used by the orchestration-order test:
// it records the buffering stage on the first Read and the single-point close
// on Close (10-arch §7, 12-perf §3.1).
type midRecordingBody struct {
	r          io.Reader
	rec        *midRecorder
	bufferOnce sync.Once
}

// Read records the buffer event once, then delegates to the wrapped reader.
func (b *midRecordingBody) Read(p []byte) (int, error) {
	b.bufferOnce.Do(func() { b.rec.record("buffer") })
	return b.r.Read(p)
}

// Close records the close event (single-point close, 12-perf §3.1).
func (b *midRecordingBody) Close() error {
	b.rec.record("close")
	return nil
}

// midStubResponse builds a synthetic *http.Response carrying bodyRC as its
// Body, so close tracking works without a real network round trip.
func midStubResponse(req *http.Request, status int, contentType string, bodyRC io.ReadCloser, contentLength int64) *http.Response {
	header := http.Header{}
	if contentType != "" {
		header.Set("Content-Type", contentType)
	}
	return &http.Response{
		StatusCode:    status,
		Status:        strconv.Itoa(status) + " " + http.StatusText(status),
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        header,
		Body:          bodyRC,
		ContentLength: contentLength,
		Request:       req,
	}
}

// midCloseIdleConns registers idle-connection cleanup so real-request tests
// keep the package-wide goleak guard (leak_test.go) green: New() pools
// keep-alive connections on http.DefaultTransport and Client.Close only
// arrives in M3-04.
func midCloseIdleConns(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		http.DefaultTransport.(*http.Transport).CloseIdleConnections()
	})
}

// TestMiddleware_OrchestrationOrder pins the §7 data-flow ordering of the M1
// pipeline: encode -> build -> RoundTrip -> buffer -> decode, with the
// single-point close firing last when execute returns. A custom RoundTripper
// observes the built request and the response-body lifecycle.
func TestMiddleware_OrchestrationOrder(t *testing.T) {
	rec := &midRecorder{}

	c := New()
	// Custom encoder records the encode stage (HK-008) and emits known bytes.
	c.SetEncoder("application/json", EncoderFunc(func(w io.Writer, v any) error {
		rec.record("encode")
		_, err := w.Write([]byte(`{"encoded":true}`))
		return err
	}))
	// Custom decoder records the decode stage (HK-009).
	c.SetDecoder("application/json", DecoderFunc(func(r io.Reader, v any) error {
		rec.record("decode")
		return nil
	}))
	// Custom RoundTripper records the round-trip stage, captures the built
	// request and returns a body that records buffer/close.
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		rec.record("roundtrip")
		reqBody, _ := io.ReadAll(req.Body)
		rec.captureRequest(req, string(reqBody))

		const respBody = `{"ok":true}`
		return &http.Response{
			StatusCode:    http.StatusOK,
			Status:        "200 OK",
			Proto:         "HTTP/1.1",
			ProtoMajor:    1,
			ProtoMinor:    1,
			Header:        http.Header{"Content-Type": []string{"application/json"}},
			Body:          &midRecordingBody{r: strings.NewReader(respBody), rec: rec},
			ContentLength: int64(len(respBody)),
			Request:       req,
		}, nil
	})

	var target map[string]any
	resp, err := c.R().
		SetBody(map[string]any{"a": 1}).
		SetResult(&target).
		Execute(http.MethodPost, "/orchestrate")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	// Ordering of the orchestration main flow (10-arch §7): the close is the
	// deferred single-point cleanup and therefore fires after decode.
	require.Equal(t,
		[]string{"encode", "roundtrip", "buffer", "decode", "close"},
		rec.snapshot(),
		"pipeline stages MUST run in the §7 data-flow order")

	// The build stage produced a request carrying the encoded body and the
	// default Content-Type for an encoded body (T-103), proving encode->build.
	require.Equal(t, http.MethodPost, rec.gotMethod)
	require.Contains(t, rec.gotURL, "/orchestrate")
	require.Equal(t, `{"encoded":true}`, rec.gotBody)
	require.Equal(t, "application/json", rec.gotCT)
}

// M2-14: hook order invariant assertions land here

// TestMiddleware_BodyClosedOnSuccess pins the single-point close guarantee on
// the success path (12-perf §3.1): the buffered response body is closed
// exactly once by the engine's deferred drainAndClose.
func TestMiddleware_BodyClosedOnSuccess(t *testing.T) {
	body := []byte(`{"ok":true}`)
	trc := &trackingReadCloser{Reader: bytes.NewReader(body)}

	c := New()
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusOK, "application/json", trc, int64(len(body))), nil
	})

	resp, err := c.R().Get("/ok")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())
	require.True(t, trc.closed.Load(), "body MUST be closed on the success path (12-perf §3.1)")
	require.Equal(t, int32(1), trc.closeCount.Load(), "single-point close: Close MUST run exactly once")
}

// TestMiddleware_BodyClosedOnHTTPError pins the single-point close on the
// non-2xx path (12-perf §3.1): with errorOnNon2xx disabled (default) a 500 is
// not an error, yet the body is still closed exactly once.
func TestMiddleware_BodyClosedOnHTTPError(t *testing.T) {
	body := []byte(`{"error":"boom"}`)
	trc := &trackingReadCloser{Reader: bytes.NewReader(body)}

	c := New() // errorOnNon2xx defaults to false
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusInternalServerError, "application/json", trc, int64(len(body))), nil
	})

	resp, err := c.R().Get("/fail")
	require.NoError(t, err, "non-2xx MUST NOT be an error when errorOnNon2xx is off (T-99)")
	require.True(t, resp.IsError())
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode())
	require.True(t, trc.closed.Load(), "body MUST be closed on the HTTP-error path (12-perf §3.1)")
	require.Equal(t, int32(1), trc.closeCount.Load(), "single-point close: Close MUST run exactly once")
}

// TestMiddleware_BodyClosedOnDecodeFailure pins the single-point close on the
// decode-failure path (12-perf §3.1): a codec error short-circuits the return,
// but the deferred drainAndClose still closes the body exactly once.
func TestMiddleware_BodyClosedOnDecodeFailure(t *testing.T) {
	body := []byte(`not valid json`)
	trc := &trackingReadCloser{Reader: bytes.NewReader(body)}

	c := New() // built-in JSON decoder
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusOK, "application/json", trc, int64(len(body))), nil
	})

	var target map[string]any
	resp, err := c.R().SetResult(&target).Get("/bad-json")
	require.Error(t, err, "a decode failure MUST surface as an error (C4)")
	require.NotNil(t, resp)
	require.True(t, trc.closed.Load(), "body MUST be closed on the decode-failure path (12-perf §3.1)")
	require.Equal(t, int32(1), trc.closeCount.Load(), "single-point close: Close MUST run exactly once")
}

// TestMiddleware_SetErrorOnNon2xx_EnginePath covers the engine-level contract
// that complements the Client-level T-98/T-99 (delivered in M1-11): with
// errorOnNon2xx enabled a non-2xx response returns a non-nil error while the
// Response stays authoritative for the status, and the status error is NOT
// stored in Response.err (response.go contract; 11-api §2.2).
func TestMiddleware_SetErrorOnNon2xx_EnginePath(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	midCloseIdleConns(t)
	c := newTestClient(t, srv).SetErrorOnNon2xx(true)

	resp, err := c.R().Get("/missing")
	require.Error(t, err, "errorOnNon2xx: a non-2xx MUST return an error (T-98)")
	require.NotNil(t, resp)
	require.True(t, resp.IsError(), "the Response stays authoritative for the status")
	require.Equal(t, http.StatusNotFound, resp.StatusCode())
	require.Nil(t, resp.err, "the HTTP status error MUST NOT be stored in Response.err (response.go contract)")
}

// TestMiddleware_BufferResponseBody_ContentLength covers the observable part of
// the Content-Length-driven preallocation semantics (12-perf §6.2 rule 9): a
// known-empty body (ContentLength==0) skips buffering and reads nil, while a
// known or unknown (-1) length buffers the full body.
func TestMiddleware_BufferResponseBody_ContentLength(t *testing.T) {
	tests := []struct {
		name          string
		contentLength int64
		body          string
		want          []byte
	}{
		{name: "known empty skips buffering", contentLength: 0, body: "ignored-bytes", want: nil},
		{name: "known length buffers fully", contentLength: 5, body: "hello", want: []byte("hello")},
		{name: "unknown length buffers fully", contentLength: -1, body: "chunked-data", want: []byte("chunked-data")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := &http.Response{
				ContentLength: tt.contentLength,
				Body:          io.NopCloser(strings.NewReader(tt.body)),
			}
			got, err := bufferResponseBody(raw, 0)
			require.NoError(t, err)
			if tt.want == nil {
				require.Nil(t, got, "ContentLength==0 MUST skip buffering and read nil (12-perf §6.2 rule 9)")
				return
			}
			require.Equal(t, tt.want, got)
		})
	}
}
