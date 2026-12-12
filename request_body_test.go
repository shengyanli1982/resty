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
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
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

// TestRequestBody_ContentTypeProvenance is the P2-6 pin (L5 code-quality
// report P2-6): the automatic Content-Type installed by a body setter is
// REPLACED when the body representation switches (form→json / json→form keep
// the declared type consistent with the actual encoding), while an explicit
// user Content-Type — set via SetHeader/AddHeader/SetHeaders before OR after
// the body setter — always wins (provenance tracked via the pending
// autoContentType field).
//
// C2 (ERC3) representation note: the automatic value DEFERS into the
// request-level autoContentType field instead of materializing into the
// header map at the setter; the build stage applies it to the wire request
// (middleware.go merge region). The white-box assertions below therefore
// read the pending field, and the E2E pairs
// (TestRequestBody_FormThenJSON_EncodesConsistently /
// TestRequestBody_JSONThenForm_EncodesConsistently) pin the resulting wire
// headers. AddHeader still materializes a pending value before appending,
// so the explicit multi-value sequences keep their exact former form.
func TestRequestBody_ContentTypeProvenance(t *testing.T) {
	t.Run("form then json switches the automatic type", func(t *testing.T) {
		r := New().R()
		r.SetFormData(map[string]string{"a": "1"}).SetJSONBody(map[string]int{"b": 2})
		assert.Equal(t, "application/json", r.autoContentType,
			"the stale automatic form type MUST be replaced by the JSON type (P2-6)")
		assert.Empty(t, r.header.Get("Content-Type"),
			"C2: the automatic value stays deferred from the header map until build time")
	})

	t.Run("json then form switches the automatic type", func(t *testing.T) {
		r := New().R()
		r.SetJSONBody(map[string]int{"b": 2}).SetFormDataFromValues(url.Values{"a": []string{"1"}})
		assert.Equal(t, "application/x-www-form-urlencoded", r.autoContentType,
			"the stale automatic JSON type MUST be replaced by the form type (P2-6)")
	})

	t.Run("explicit SetHeader before the body setter wins", func(t *testing.T) {
		r := New().R()
		r.SetHeader("Content-Type", "text/plain").SetJSONBody(map[string]int{"b": 2})
		assert.Equal(t, "text/plain", r.header.Get("Content-Type"),
			"an explicit user Content-Type is NEVER overwritten (11-api §3.2)")
		assert.Empty(t, r.autoContentType)
		r.SetFormData(map[string]string{"a": "1"})
		assert.Equal(t, "text/plain", r.header.Get("Content-Type"),
			"the explicit value survives later body setters as well")
	})

	t.Run("explicit SetHeader after a body setter clears the provenance", func(t *testing.T) {
		r := New().R()
		r.SetJSONBody(map[string]int{"b": 2}).SetHeader("Content-Type", "text/csv")
		assert.Equal(t, "text/csv", r.header.Get("Content-Type"))
		assert.Empty(t, r.autoContentType, "the explicit set clears the automatic provenance")
		r.SetFormData(map[string]string{"a": "1"})
		assert.Equal(t, "text/csv", r.header.Get("Content-Type"),
			"the user value now wins over the body-setter default (P2-6)")
	})

	t.Run("lowercase explicit key clears the provenance too", func(t *testing.T) {
		r := New().R()
		r.SetJSONBody(map[string]int{"b": 2}).SetHeader("content-type", "text/csv")
		assert.Equal(t, "text/csv", r.header.Get("Content-Type"),
			"http.Header canonicalizes — the comparison MUST as well")
		assert.Empty(t, r.autoContentType)
	})

	t.Run("AddHeader marks the Content-Type explicit", func(t *testing.T) {
		r := New().R()
		r.SetJSONBody(map[string]int{"b": 2}).AddHeader("Content-Type", "text/csv")
		assert.Equal(t, []string{"application/json", "text/csv"}, r.header.Values("Content-Type"))
		assert.Empty(t, r.autoContentType, "AddHeader is an explicit user act (P2-6)")
		r.SetFormDataFromValues(url.Values{"a": []string{"1"}})
		assert.Equal(t, []string{"application/json", "text/csv"}, r.header.Values("Content-Type"),
			"the body setter MUST NOT touch the explicit multi-value header")
	})

	t.Run("SetHeaders batch marks the Content-Type explicit", func(t *testing.T) {
		r := New().R()
		r.SetJSONBody(map[string]int{"b": 2}).
			SetHeaders(map[string]string{"Content-Type": "text/csv", "X-A": "1"})
		assert.Equal(t, "text/csv", r.header.Get("Content-Type"))
		assert.Equal(t, "1", r.header.Get("X-A"))
		assert.Empty(t, r.autoContentType)
		r.SetFormData(map[string]string{"a": "1"})
		assert.Equal(t, "text/csv", r.header.Get("Content-Type"))
	})

	t.Run("non-Content-Type headers keep the provenance", func(t *testing.T) {
		r := New().R()
		r.SetJSONBody(map[string]int{"b": 2}).SetHeader("X-A", "1")
		assert.NotEmpty(t, r.autoContentType,
			"only an explicit Content-Type clears the automatic provenance")
		r.SetFormData(map[string]string{"a": "1"})
		assert.Equal(t, "application/x-www-form-urlencoded", r.autoContentType)
	})
}

// TestRequestBody_FormThenJSON_EncodesConsistently is the P2-6 end-to-end
// regression: the former behavior sent a JSON body under the stale form
// Content-Type, and the encoder lookup short-circuited with the confusing
// "codec not found for content type" error (the report's computed evidence).
// Now the wire request declares application/json and carries the JSON body.
func TestRequestBody_FormThenJSON_EncodesConsistently(t *testing.T) {
	srv := newTestServer(t, echoHandler(t))
	c := newReqTestClient(t, srv)

	resp, err := c.R().
		SetFormData(map[string]string{"a": "1"}).
		SetJSONBody(reqTestUser{ID: 7, Name: "Alice"}).
		Post("/p26")
	require.NoError(t, err,
		"the representation switch MUST NOT fail the encoder lookup (P2-6)")
	require.True(t, resp.IsSuccess())

	echo := decodeReqTestEcho(t, resp)
	require.Equal(t, []string{"application/json"}, echo.Headers["Content-Type"],
		"the declared type matches the actual encoding")
	var got reqTestUser
	require.NoError(t, json.Unmarshal([]byte(echo.Body), &got))
	require.Equal(t, reqTestUser{ID: 7, Name: "Alice"}, got)
}

// TestRequestBody_JSONThenForm_EncodesConsistently is the reverse-direction
// end-to-end pin: the JSON representation switches to form, and the wire
// request declares the form type with urlencoded bytes.
func TestRequestBody_JSONThenForm_EncodesConsistently(t *testing.T) {
	srv := newTestServer(t, echoHandler(t))
	c := newReqTestClient(t, srv)

	resp, err := c.R().
		SetJSONBody(reqTestUser{ID: 7, Name: "Alice"}).
		SetFormData(map[string]string{"b": "2", "a": "1"}).
		Post("/p26-rev")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	echo := decodeReqTestEcho(t, resp)
	require.Equal(t, []string{"application/x-www-form-urlencoded"}, echo.Headers["Content-Type"])
	require.Equal(t, "a=1&b=2", echo.Body,
		"the form body is urlencoded with sorted keys (T-107 semantics)")
}

// TestRequestBody_SetJSONBody_AllocFree is the C2 allocation pin (ERC3 perf
// report §5): SetJSONBody MUST NOT allocate for the automatic
// Content-Type — the value defers into the request-level autoContentType
// field and the header map is built at merge time (middleware.go build
// stage) — so a fresh R().SetJSONBody(map) chain allocates nothing at all
// when the request stays local (the compiler stack-allocates the &Request;
// the former eager make(http.Header, 4) plus its header.Set value slice
// cost two heap allocations per JSON-body request, B2/B5 flat evidence,
// request_body.go). The payload is a map (single-word reference) so the
// r.body interface conversion stays allocation-free and the pin isolates
// the setter's own cost.
func TestRequestBody_SetJSONBody_AllocFree(t *testing.T) {
	c := New()
	payload := map[string]int{"b": 2}

	allocs := testing.AllocsPerRun(100, func() {
		r := c.R()
		r.SetJSONBody(payload)
	})
	require.Equal(t, float64(0), allocs,
		"R().SetJSONBody MUST stay allocation-free; the automatic Content-Type is deferred, header-map free (C2)")
}
