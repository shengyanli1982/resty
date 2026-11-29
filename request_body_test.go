package resty

// Body-setting tests for Request.
//
// SSOT: docs/design/14-testing-strategy.md §3.2 (T-104~T-107) and
// docs/design/11-api-design.md §3.2. Per the M1-12 task card the T-106
// assertion is scoped to SetBodyStream flipping isBodyStream; the
// ErrBodyStreamNoRetry short-circuit is wired into the retry engine in M2-07
// and gets re-verified there (14-testing T-143).

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// reqTestFailEncoder fails the test when invoked. Registering it for
// application/json proves that pass-through bodies never reach an Encoder
// (14-testing T-104/T-105: "MUST 直通（不调用 Encoder）").
type reqTestFailEncoder struct{ t *testing.T }

// Encode records the contract violation and returns an error so the request
// would also fail at engine level if a pass-through body were ever encoded.
func (e reqTestFailEncoder) Encode(io.Writer, any) error {
	e.t.Error("Encoder MUST NOT be called for a pass-through body (T-104/T-105)")
	return errors.New("reqTestFailEncoder: must not be called")
}

// TestRequest_SetBody_ByteSliceDirect is T-104: a []byte body MUST be passed
// through verbatim without an Encoder call and MUST NOT get an automatic
// Content-Type (14-testing §3.2 T-104, 11-api §3.2).
func TestRequest_SetBody_ByteSliceDirect(t *testing.T) {
	srv := newTestServer(t, echoHandler(t))
	c := newReqTestClient(t, srv).SetEncoder("application/json", reqTestFailEncoder{t})

	resp, err := c.R().SetBody([]byte("raw")).Post("/raw")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	echo := decodeReqTestEcho(t, resp)
	require.Equal(t, "raw", echo.Body)
	require.NotContains(t, echo.Headers, "Content-Type",
		"pass-through bodies MUST NOT get an automatic Content-Type")
}

// TestRequest_SetBody_StringDirect is T-105: a string body follows the same
// pass-through semantics as []byte (14-testing §3.2 T-105, 11-api §3.2).
func TestRequest_SetBody_StringDirect(t *testing.T) {
	srv := newTestServer(t, echoHandler(t))
	c := newReqTestClient(t, srv).SetEncoder("application/json", reqTestFailEncoder{t})

	resp, err := c.R().SetBody("hello").Post("/raw")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	echo := decodeReqTestEcho(t, resp)
	require.Equal(t, "hello", echo.Body)
	require.NotContains(t, echo.Headers, "Content-Type",
		"pass-through bodies MUST NOT get an automatic Content-Type")
}

// TestRequest_SetBody_ReaderInferredAsStream covers the io.Reader inference
// branch of SetBody (11-api §3.2): a Reader body MUST behave identically to
// SetBodyStream — recorded as a non-replayable stream with the byte-oriented
// representations cleared. It also pins the "last call wins" replacement
// rule documented on SetBody.
func TestRequest_SetBody_ReaderInferredAsStream(t *testing.T) {
	r := New().R()
	reader := strings.NewReader("stream payload")

	// A prior pass-through body MUST be cleared when a stream replaces it
	// ("SetBody replaces any previously configured body representation").
	r.SetBody([]byte("raw"))
	require.NotNil(t, r.bodyBytes)

	ret := r.SetBody(reader)
	require.Same(t, r, ret)
	require.True(t, r.isBodyStream, "SetBody(io.Reader) MUST flag the body as a non-replayable stream")
	require.Same(t, reader, r.bodyStream, "the stream MUST be recorded as given")
	require.Nil(t, r.bodyBytes, "the replaced pass-through body MUST be cleared")
	require.Nil(t, r.body, "no encode-pending value MUST remain after a stream body is set")
}

// TestRequest_SetBodyStream_DisablesRetry is T-106 (M1 scope per the task
// card): SetBodyStream marks the body as a non-replayable stream. The
// ErrBodyStreamNoRetry short-circuit for retryCount>0 is wired into the retry
// engine in M2-07 and re-verified there (11-api §3.2, 14-testing T-106/T-143).
func TestRequest_SetBodyStream_DisablesRetry(t *testing.T) {
	r := New().R()
	reader := strings.NewReader("stream payload")

	ret := r.SetBodyStream(reader)
	require.Same(t, r, ret)
	require.True(t, r.isBodyStream, "SetBodyStream MUST flag the body as a non-replayable stream")
	require.Same(t, reader, r.bodyStream, "the stream MUST be recorded as given")
}

// TestRequest_SetFormData is T-107: form data MUST be sent as
// application/x-www-form-urlencoded with a correctly encoded body
// (14-testing §3.2 T-107, 11-api §3.2).
func TestRequest_SetFormData(t *testing.T) {
	srv := newTestServer(t, echoHandler(t))
	c := newReqTestClient(t, srv)

	resp, err := c.R().
		SetFormData(map[string]string{"b": "2", "a": "1", "msg": "hello world"}).
		Post("/form")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	echo := decodeReqTestEcho(t, resp)
	require.Equal(t, []string{"application/x-www-form-urlencoded"}, echo.Headers["Content-Type"])
	require.Equal(t, "a=1&b=2&msg=hello+world", echo.Body,
		"x-www-form-urlencoded encoding: sorted keys, space as +")
}

// TestRequest_SetJSONBody_EncodesAsJSON covers the SetJSONBody entry of
// 11-api §3.2 (no T-xx row): v is forced through the JSON Encoder and the
// request declares application/json, even for types SetBody would pass
// through verbatim.
func TestRequest_SetJSONBody_EncodesAsJSON(t *testing.T) {
	srv := newTestServer(t, echoHandler(t))
	c := newReqTestClient(t, srv)

	resp, err := c.R().SetJSONBody(reqTestUser{ID: 7, Name: "Alice"}).Post("/json")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	echo := decodeReqTestEcho(t, resp)
	require.Equal(t, []string{"application/json"}, echo.Headers["Content-Type"])
	var got reqTestUser
	require.NoError(t, json.Unmarshal([]byte(echo.Body), &got))
	require.Equal(t, reqTestUser{ID: 7, Name: "Alice"}, got)

	// Force-JSON semantics: a string body is JSON-encoded (quoted) instead of
	// passed through as SetBody would (11-api §3.2). A raw pass-through would
	// not parse as JSON, so the Unmarshal below also pins the encoding path.
	respStr, errStr := c.R().SetJSONBody("hello").Post("/json")
	require.NoError(t, errStr)
	require.True(t, respStr.IsSuccess())

	echoStr := decodeReqTestEcho(t, respStr)
	require.Equal(t, []string{"application/json"}, echoStr.Headers["Content-Type"])
	var gotStr string
	require.NoError(t, json.Unmarshal([]byte(echoStr.Body), &gotStr))
	require.Equal(t, "hello", gotStr)
}
