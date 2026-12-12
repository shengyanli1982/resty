package resty

// Response body-access unit tests (M1-14).
//
// Assertion SSOT: docs/design/14-testing-strategy.md §3.2.6 (T-150~T-152)
// and docs/design/11-api-design.md §4.2 (String/Bytes/Body/RawBody) plus
// §3.8 (SetDoNotParseResponse streaming mode: the engine neither buffers,
// closes nor decodes the body — close responsibility transfers to the
// caller, 04-conv F08).
//
// The body-close assertions use testutil_test.go's trackingReadCloser
// (T-89 subset, contract C-12). File-local helpers carry the respBodyTest
// prefix because parallel test waves write into this same package.

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// respBodyTestReleaseIdleConns sweeps the GLOBAL http.DefaultTransport idle
// pool after tests that issue real requests through stdlib/fallback
// transports, keeping the package-wide goleak guard (leak_test.go) green.
// P2-11 note: New() clients pool on their own private clone, released via
// newTestClient's t.Cleanup(c.Close) or an explicit Close. Local to this file
// per the M1-14 dispatch (no cross-file references to other workers' helpers).
func respBodyTestReleaseIdleConns() {
	http.DefaultTransport.(*http.Transport).CloseIdleConnections()
}

// respBodyTestSyntheticRT returns a RoundTripper answering every request
// with a synthetic 200 OK whose body is the given tracked ReadCloser, making
// the engine's body-close behavior observable (T-89 subset) without any
// network I/O. The client dispatches through httpClient.Transport, which
// these tests replace directly (an M1-era pattern predating the SetTransport
// setter).
func respBodyTestSyntheticRT(body io.ReadCloser, contentLength int64) roundTripperFunc {
	return func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode:    http.StatusOK,
			Status:        "200 OK",
			Header:        make(http.Header),
			Body:          body,
			ContentLength: contentLength,
			Request:       req,
		}, nil
	}
}

// TestResponse_Body_BufferedBytes is T-150: with the server returning
// "hello", resp.String() == "hello", resp.Bytes() == []byte("hello") and
// resp.Body() is readable (11-api §4.2).
func TestResponse_Body_BufferedBytes(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("hello"))
	})
	c := newTestClient(t, srv)
	t.Cleanup(respBodyTestReleaseIdleConns)

	resp, err := c.R().Get("/hello")
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.Equal(t, "hello", resp.String())
	assert.Equal(t, []byte("hello"), resp.Bytes())

	bodyData, err := io.ReadAll(resp.Body())
	require.NoError(t, err)
	assert.Equal(t, []byte("hello"), bodyData, "Body() MUST be readable (11-api §4.2)")
}

// TestResponse_StreamMode_NoBuffer is T-151: SetDoNotParseResponse(true) →
// resp.String() == "" (nothing is buffered; Bytes() is a zero value too,
// 11-api §3.8) and resp.RawBody() MUST be readable and MUST be closed by the
// user — the engine transfers close responsibility (04-conv F08) and MUST
// NOT close the body itself (trackingReadCloser assertion, T-89 subset).
func TestResponse_StreamMode_NoBuffer(t *testing.T) {
	t.Run("raw body is readable and user-owned", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write([]byte("stream-payload"))
		})
		c := newTestClient(t, srv)
		t.Cleanup(respBodyTestReleaseIdleConns)

		resp, err := c.R().SetDoNotParseResponse(true).Get("/stream")
		require.NoError(t, err)
		require.NotNil(t, resp)

		// Streaming mode MUST NOT buffer (11-api §3.8, T-151: String()=="").
		assert.Equal(t, "", resp.String())
		assert.Nil(t, resp.Bytes())

		// RawBody MUST be readable; its lifecycle now belongs to the caller.
		raw := resp.RawBody()
		require.NotNil(t, raw)
		data, err := io.ReadAll(raw)
		require.NoError(t, err)
		assert.Equal(t, "stream-payload", string(data))

		// The user MUST close it (responsibility transfer, 04-conv F08).
		require.NoError(t, raw.Close())
	})

	t.Run("engine does not close the body", func(t *testing.T) {
		payload := "payload"
		trc := &trackingReadCloser{Reader: strings.NewReader(payload)}
		c := New()
		c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
		c.httpClient.Transport = respBodyTestSyntheticRT(trc, int64(len(payload)))

		resp, err := c.R().SetDoNotParseResponse(true).Get("http://stream.invalid/x")
		require.NoError(t, err)
		require.NotNil(t, resp)

		assert.Equal(t, int32(0), trc.closeCount.Load(),
			"streaming mode: the engine MUST NOT close the body (11-api §3.8)")

		// Responsibility transfer: from here on closing is the caller's job.
		raw := resp.RawBody()
		require.NotNil(t, raw)
		require.NoError(t, raw.Close())
		assert.Equal(t, int32(1), trc.closeCount.Load())
		assert.True(t, trc.closed.Load())
	})
}

// TestResponse_RawBody_ClosedInBufferMode is T-152: in buffered mode the
// engine already drained and closed the body, so reading resp.RawBody() MUST
// return an error (11-api §4.2: RawBody returns a closed ReadCloser there;
// String/Bytes/Body are the buffered-mode accessors). The trackingReadCloser
// run pins the engine-side close to exactly once (T-89 subset; contract C-08
// single deferred cleanup point).
func TestResponse_RawBody_ClosedInBufferMode(t *testing.T) {
	t.Run("reading the closed raw body errors", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write([]byte("hello"))
		})
		c := newTestClient(t, srv)
		t.Cleanup(respBodyTestReleaseIdleConns)

		resp, err := c.R().Get("/buffered")
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, "hello", resp.String(),
			"the body MUST be buffered before the engine closes it")

		raw := resp.RawBody()
		require.NotNil(t, raw,
			"buffered mode: RawBody returns the (closed) ReadCloser, not nil (11-api §4.2)")
		_, readErr := io.ReadAll(raw)
		assert.Error(t, readErr, "reading the engine-closed body MUST return an error")
	})

	t.Run("engine closes the body exactly once", func(t *testing.T) {
		payload := "payload"
		trc := &trackingReadCloser{Reader: strings.NewReader(payload)}
		c := New()
		c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
		c.httpClient.Transport = respBodyTestSyntheticRT(trc, int64(len(payload)))

		resp, err := c.R().Get("http://buffered.invalid/x")
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, payload, resp.String())

		assert.Equal(t, int32(1), trc.closeCount.Load(),
			"buffered mode: the engine MUST close the body exactly once (T-89 subset)")
		assert.True(t, trc.closed.Load())
	})
}
