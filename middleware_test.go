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
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/go-logr/logr"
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

// === M1-G coverage wave: helpers (mid* prefix, C-12) ===

// midPlainReader wraps an io.Reader without exposing a sniffable concrete
// type, so net/http can neither derive a ContentLength nor build a GetBody
// snapshot from it: the request goes on the wire with unknown length, which
// is the documented streaming-body contract (11-api §3.2).
type midPlainReader struct {
	r io.Reader
}

// Read implements io.Reader by delegating to the wrapped reader.
func (p midPlainReader) Read(b []byte) (int, error) { return p.r.Read(b) }

// errMidReadBoom is the sentinel returned by midErrReader (fault injection,
// 14-testing §4.2).
var errMidReadBoom = errors.New("mid: body read boom")

// midErrReader always fails Read with errMidReadBoom, simulating a response
// body that breaks mid-read (14-testing §4.2).
type midErrReader struct{}

// Read implements io.Reader and always returns errMidReadBoom.
func (midErrReader) Read([]byte) (int, error) { return 0, errMidReadBoom }

// midLogSink is a minimal logr.LogSink so same-package tests can assign
// Client.logger a non-discard logger (logr.Discard().IsZero() is true, so a
// default client never takes the logger-injection arm). It records nothing;
// identity comparison via Logger.GetSink is the assertion surface. SetLogger
// arrives in M3-04.
type midLogSink struct{}

// Init implements logr.LogSink.
func (midLogSink) Init(logr.RuntimeInfo) {}

// Enabled implements logr.LogSink.
func (midLogSink) Enabled(int) bool { return false }

// Info implements logr.LogSink.
func (midLogSink) Info(int, string, ...any) {}

// Error implements logr.LogSink.
func (midLogSink) Error(error, string, ...any) {}

// WithValues implements logr.LogSink.
func (s midLogSink) WithValues(...any) logr.LogSink { return s }

// WithName implements logr.LogSink.
func (s midLogSink) WithName(string) logr.LogSink { return s }

// === M1-G coverage wave: engine branch tests ===

// TestMiddleware_Execute_ClosedClient covers the fail-fast arm of the engine
// entry (11-api §2.5: requests issued after Close return ErrClientClosed).
// Close itself arrives in M3-04; the atomic closed flag is authoritative from
// now on, so the test flips the flag directly. The Response is built via
// newResponse without a raw response: every getter safely reports zero
// values (A2, contract C-01) and nothing is dispatched.
func TestMiddleware_Execute_ClosedClient(t *testing.T) {
	c := New()
	transportCalled := false
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		transportCalled = true
		return nil, errMidReadBoom // MUST never be reached
	})
	c.closed.Store(true)

	resp, err := c.R().Get("/after-close")

	require.ErrorIs(t, err, ErrClientClosed, "requests after Close MUST fail with ErrClientClosed (11-api §2.5)")
	require.False(t, transportCalled, "a closed client MUST NOT dispatch the request")
	require.NotNil(t, resp, "engine-level failures still return a Response (C-01)")
	require.Equal(t, 0, resp.StatusCode(), "no raw response was received: getters report zero values (A2)")
	require.True(t, resp.IsError(), "a zero-value Response reads as erroneous (response.go, T-147)")
	require.Nil(t, resp.RawResponse())
	require.Nil(t, resp.Bytes())
	require.True(t, resp.ReceivedAt().IsZero())
}

// TestMiddleware_Execute_EncodeLookupMiss covers the encoding-stage
// short-circuit (HK-008, 11-api §6 C3; the engine-level face of T-124): a
// pending body under an unregistered Content-Type returns a NotFound
// *CodecError, the request is never sent, and the Response reports zero
// values (C-01/A2).
func TestMiddleware_Execute_EncodeLookupMiss(t *testing.T) {
	c := New()
	transportCalled := false
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		transportCalled = true
		return nil, errMidReadBoom
	})

	resp, err := c.R().
		SetHeader("Content-Type", "text/csv").
		SetBody(map[string]any{"a": 1}).
		Execute(http.MethodPost, "/encode-miss")

	require.Error(t, err)
	var ce *CodecError
	require.True(t, errors.As(err, &ce), "a registry miss MUST surface as *CodecError (C3)")
	require.Equal(t, "encode", ce.Op)
	require.Equal(t, "text/csv", ce.ContentType)
	require.True(t, ce.NotFound, "an unregistered Content-Type is a lookup miss, never a silent fallback")
	require.False(t, ce.Panicked)
	require.ErrorIs(t, err, ErrCodecNotFound)
	require.False(t, transportCalled, "the engine MUST short-circuit before anything is sent")
	require.NotNil(t, resp)
	require.Equal(t, 0, resp.StatusCode())
	require.Nil(t, resp.RawResponse())
}

// TestMiddleware_Execute_EncodeCodecFailure covers the encode-failure wrap
// (HK-008, 11-api §7.4 wrap rules 1/3): a codec error returns as
// *CodecError{Op:"encode"} carrying the raw error in Err (errors.Is chain
// preserved) and the normalized — lower-cased, parameter-stripped — key as
// ContentType (11-api §6 C1/C2, error_codec.go field contract).
func TestMiddleware_Execute_EncodeCodecFailure(t *testing.T) {
	errCodecBoom := errors.New("mid: encoder boom")
	c := New()
	c.SetEncoder("application/x-boom", EncoderFunc(func(w io.Writer, v any) error {
		return errCodecBoom
	}))
	transportCalled := false
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		transportCalled = true
		return nil, errMidReadBoom
	})

	resp, err := c.R().
		SetHeader("Content-Type", "Application/X-Boom; charset=utf-8").
		SetBody(map[string]string{"k": "v"}).
		Execute(http.MethodPost, "/encode-boom")

	require.Error(t, err)
	var ce *CodecError
	require.True(t, errors.As(err, &ce))
	require.Equal(t, "encode", ce.Op)
	require.Equal(t, "application/x-boom", ce.ContentType, "ContentType carries the normalized lookup key")
	require.False(t, ce.NotFound)
	require.False(t, ce.Panicked)
	require.ErrorIs(t, err, errCodecBoom, "the raw codec error MUST stay in the errors.Is chain")
	require.False(t, transportCalled, "an encode failure MUST short-circuit before dispatch")
	require.NotNil(t, resp)
	require.Equal(t, 0, resp.StatusCode())
}

// TestMiddleware_Execute_BodyStreamPassthrough covers the streaming arm of
// the build stage (11-api §3.2): a SetBodyStream body is sent as-is without
// buffering. midPlainReader hides the concrete reader type, so net/http
// cannot derive a length: the request goes out with unknown ContentLength
// (chunked on the wire) and no GetBody snapshot (non-replayable).
func TestMiddleware_Execute_BodyStreamPassthrough(t *testing.T) {
	var gotBody string
	var gotLength int64
	var gotGetBody bool
	respBody := &trackingReadCloser{Reader: strings.NewReader("")}

	c := New()
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		b, _ := io.ReadAll(req.Body)
		gotBody = string(b)
		gotLength = req.ContentLength
		gotGetBody = req.GetBody != nil
		return midStubResponse(req, http.StatusOK, "", respBody, 0), nil
	})

	resp, err := c.R().
		SetBodyStream(midPlainReader{r: strings.NewReader("streamed-payload")}).
		Execute(http.MethodPost, "/stream")

	require.NoError(t, err)
	require.True(t, resp.IsSuccess())
	require.Equal(t, "streamed-payload", gotBody, "the stream MUST be sent as-is (11-api §3.2)")
	require.Equal(t, int64(0), gotLength, "a streaming body has no knowable length: 0 → chunked (11-api §3.2)")
	require.False(t, gotGetBody, "a plain stream is non-replayable: no GetBody snapshot")
	require.True(t, respBody.closed.Load(), "the response body is still closed by the engine (12-perf §3.1)")
}

// TestMiddleware_Execute_RequestBuildError covers the
// http.NewRequestWithContext failure path (contract C-01): an invalid method
// is rejected at build time — before any dispatch — and returns an
// engine-level error alongside a zero-value Response (A2).
func TestMiddleware_Execute_RequestBuildError(t *testing.T) {
	c := New()
	transportCalled := false
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		transportCalled = true
		return nil, errMidReadBoom
	})

	resp, err := c.R().Execute("INVALID METHOD", "/build-error")

	require.Error(t, err, "an invalid HTTP method MUST fail the build stage")
	require.False(t, transportCalled, "a build failure MUST short-circuit before dispatch")
	require.NotNil(t, resp)
	require.Equal(t, 0, resp.StatusCode())
	require.Nil(t, resp.RawResponse())
	require.Nil(t, resp.Bytes())
}

// TestMiddleware_Execute_CookiesMerged covers the cookie build stage (11-api
// §2.2/§3.1): client-level default cookies and request-level cookies are
// both attached to the outgoing request.
func TestMiddleware_Execute_CookiesMerged(t *testing.T) {
	var captured []*http.Cookie

	c := New()
	c.SetCookie(&http.Cookie{Name: "clientck", Value: "cv"})
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		captured = req.Cookies()
		return midStubResponse(req, http.StatusOK, "", &trackingReadCloser{Reader: strings.NewReader("")}, 0), nil
	})

	_, err := c.R().
		SetCookie(&http.Cookie{Name: "reqck", Value: "rv"}).
		Get("/cookies")

	require.NoError(t, err)
	require.Len(t, captured, 2, "client-level and request-level cookies MUST both be sent")
	names := make([]string, 0, len(captured))
	values := make([]string, 0, len(captured))
	for _, ck := range captured {
		names = append(names, ck.Name)
		values = append(values, ck.Value)
	}
	require.ElementsMatch(t, []string{"clientck", "reqck"}, names)
	require.ElementsMatch(t, []string{"cv", "rv"}, values)
}

// TestMiddleware_Execute_ResponseBodyReadError covers the buffering failure
// path (12-perf §3.1): a body that breaks mid-read surfaces the raw read
// error as an engine-level error (C-01), the buffered payload stays nil, and
// the single deferred cleanup point still closes the body exactly once
// (contract C-08).
func TestMiddleware_Execute_ResponseBodyReadError(t *testing.T) {
	trc := &trackingReadCloser{Reader: midErrReader{}}

	c := New()
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusOK, "application/json", trc, 5), nil
	})

	resp, err := c.R().Get("/read-fail")

	require.ErrorIs(t, err, errMidReadBoom, "the raw body read error MUST surface (C-01)")
	require.NotNil(t, resp)
	require.NotNil(t, resp.RawResponse(), "a response was received before the read failed")
	require.Nil(t, resp.Bytes(), "no payload may be exposed from a failed buffering")
	require.True(t, trc.closed.Load(), "body MUST be closed on the buffering-failure path (12-perf §3.1)")
	require.Equal(t, int32(1), trc.closeCount.Load(), "single-point close: Close MUST run exactly once")
}

// TestMiddleware_Execute_ErrorDecodeFailure covers the non-2xx decode branch
// (HK-009, C4: decoding is never skipped silently): when the SetError target
// cannot be decoded from an error response, the failure surfaces as
// *CodecError{Op:"decode"} and the engine resets the slot so resp.Error()
// reads nil (response.go Error() contract). errorOnNon2xx stays off, so the
// decode error is the only error returned.
func TestMiddleware_Execute_ErrorDecodeFailure(t *testing.T) {
	body := []byte(`not valid json`)
	trc := &trackingReadCloser{Reader: bytes.NewReader(body)}

	c := New()
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusInternalServerError, "application/json", trc, int64(len(body))), nil
	})

	var errTarget struct {
		Message string `json:"message"`
	}
	resp, err := c.R().SetError(&errTarget).Get("/error-decode-fail")

	require.Error(t, err, "an error-body decode failure MUST surface (C4)")
	var ce *CodecError
	require.True(t, errors.As(err, &ce))
	require.Equal(t, "decode", ce.Op)
	require.False(t, ce.NotFound)
	require.NotNil(t, resp)
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode(), "the Response stays authoritative for the status")
	require.Nil(t, resp.Error(), "on decode failure the engine resets the slot so Error() reads nil (response.go contract)")
	require.True(t, trc.closed.Load(), "single-point close still owns the body (12-perf §3.1)")
	require.Equal(t, int32(1), trc.closeCount.Load())
}

// TestMiddleware_BufferResponseBody_LimitAndCap extends the ContentLength
// table with the limit and preallocation-cap semantics (T-101, 12-perf §6.2
// rule 9): an unknown (-1) length under a limit buffers at most limit bytes,
// a declared length beyond the 1 MiB cap never drives the upfront allocation
// (the buffer starts at the cap and grows amortized while the body actually
// arrives), and a failing body reader surfaces its error with a nil buffer.
func TestMiddleware_BufferResponseBody_LimitAndCap(t *testing.T) {
	t.Run("unknown length truncates to limit", func(t *testing.T) {
		raw := &http.Response{
			ContentLength: -1,
			Body:          io.NopCloser(strings.NewReader("0123456789abcdef")),
		}
		got, err := bufferResponseBody(raw, 8)
		require.NoError(t, err)
		require.Equal(t, []byte("01234567"), got, "the limit truncates the buffered payload (T-101)")
	})

	t.Run("declared length beyond cap buffers fully", func(t *testing.T) {
		raw := &http.Response{
			ContentLength: 2 * maxResponseBodyPrealloc,
			Body:          io.NopCloser(strings.NewReader("small")),
		}
		got, err := bufferResponseBody(raw, 0)
		require.NoError(t, err)
		require.Equal(t, []byte("small"), got,
			"an untrusted Content-Length bounds preallocation only, never the actual read (12-perf §6.2 rule 9)")
	})

	t.Run("read error surfaces with nil buffer", func(t *testing.T) {
		raw := &http.Response{
			ContentLength: 5,
			Body:          io.NopCloser(midErrReader{}),
		}
		got, err := bufferResponseBody(raw, 0)
		require.ErrorIs(t, err, errMidReadBoom)
		require.Nil(t, got)
	})
}

// TestMiddleware_DecodeBody_Errors covers the decode routing failures at the
// unit level (HK-009, 11-api §6 C4 / §7.4): an unregistered or unparsable
// Content-Type returns a NotFound *CodecError{Op:"decode"} (never a silent
// skip), and a codec failure wraps the raw error under the normalized key.
func TestMiddleware_DecodeBody_Errors(t *testing.T) {
	c := New()

	t.Run("registry miss", func(t *testing.T) {
		var target map[string]any
		err := c.decodeBody("text/csv", []byte("a,b"), &target)

		var ce *CodecError
		require.True(t, errors.As(err, &ce))
		require.Equal(t, "decode", ce.Op)
		require.Equal(t, "text/csv", ce.ContentType)
		require.True(t, ce.NotFound, "a missing decoder MUST short-circuit, never skip silently (C4)")
		require.ErrorIs(t, err, ErrCodecNotFound)
	})

	t.Run("unparsable content type keeps raw input", func(t *testing.T) {
		var target map[string]any
		err := c.decodeBody(`application/json; charset="unterminated`, []byte("{}"), &target)

		var ce *CodecError
		require.True(t, errors.As(err, &ce))
		require.True(t, ce.NotFound)
		require.Equal(t, `application/json; charset="unterminated`, ce.ContentType,
			"a parse failure keeps the raw input as debugging context (C-02)")
	})

	t.Run("codec failure wraps raw error", func(t *testing.T) {
		var target map[string]any
		err := c.decodeBody("application/json", []byte("not json"), &target)

		var ce *CodecError
		require.True(t, errors.As(err, &ce))
		require.Equal(t, "decode", ce.Op)
		require.Equal(t, "application/json", ce.ContentType, "ContentType carries the normalized key")
		require.False(t, ce.NotFound)
		require.Error(t, ce.Err, "the raw codec error stays accessible via Err/Unwrap")
	})
}

// TestMiddleware_InjectRequestValues_Logger covers the logger arm of the D-21
// conditional injection (11-api §8.1/§8.2): a configured (non-discard) logger
// is injected via logr.NewContext, so LoggerFromContext — and third-party
// code reading logr.FromContext — observes the very same logger. Client.logger
// is assigned directly because SetLogger only arrives in M3-04.
func TestMiddleware_InjectRequestValues_Logger(t *testing.T) {
	sink := midLogSink{}
	c := New()
	c.logger = logr.New(sink) // non-zero: logr.Discard().IsZero() == true

	ctx := injectRequestValues(context.Background(), c)

	got := LoggerFromContext(ctx)
	require.False(t, got.IsZero(), "the configured logger MUST be injected (11-api §8.2)")
	require.Equal(t, sink, got.GetSink(), "the injected logger MUST be the client logger")
	require.NotEmpty(t, RequestIDFromContext(ctx), "T-161: the request ID is non-empty when injection is enabled")
	require.False(t, StartedAtFromContext(ctx).IsZero(), "T-163: the start time is injected")
	require.Equal(t, "", ClientNameFromContext(ctx),
		"an unnamed client injects no name (per-value zero-cost omission, §8.2)")
}

// TestMiddleware_AppendQuery_EmptyEncoded covers the degenerate merge result
// (appendQuery contract: with no parameters u is returned unchanged, B1
// budget): parameter maps whose encoding is empty (keys without values) leave
// u unchanged — no dangling "?" or "&" separator is appended.
func TestMiddleware_AppendQuery_EmptyEncoded(t *testing.T) {
	tests := []struct {
		name         string
		u            string
		clientParams url.Values
		reqParams    url.Values
	}{
		{name: "client-only empty values", u: "http://x/p", clientParams: url.Values{"a": {}}, reqParams: nil},
		{name: "both sides empty values", u: "http://x/p?a=1", clientParams: url.Values{"b": {}}, reqParams: url.Values{"c": {}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.u, appendQuery(tt.u, tt.clientParams, tt.reqParams),
				"an empty encoding MUST return u unchanged (no dangling separator)")
		})
	}
}
