package resty

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// This file covers the built-in JSON codec pair registered by New for
// "application/json" (11-api §6 rule C5: the engine ships encoding/json
// based codecs; per the M1 delivery decision HTML escaping is disabled).

// jsonSample is a representative payload for round-trip and idempotency
// checks; it mixes scalars, slices, maps and a nested struct.
type jsonSample struct {
	Name   string            `json:"name"`
	Age    int               `json:"age"`
	Tags   []string          `json:"tags"`
	Meta   map[string]string `json:"meta"`
	Nested struct {
		OK bool `json:"ok"`
	} `json:"nested"`
}

// newJSONSample builds a fully populated jsonSample value.
func newJSONSample() jsonSample {
	s := jsonSample{
		Name: "gopher",
		Age:  7,
		Tags: []string{"go", "resty"},
		Meta: map[string]string{"role": "mascot"},
	}
	s.Nested.OK = true
	return s
}

// TestJSONCodec_RoundTrip verifies that a value survives Encode followed by
// Decode unchanged, which is the core correctness contract of the built-in
// JSON codec pair (11-api §6 C5).
func TestJSONCodec_RoundTrip(t *testing.T) {
	want := newJSONSample()

	var buf bytes.Buffer
	require.NoError(t, jsonEncoder{}.Encode(&buf, want))
	require.NotEmpty(t, buf.Bytes(), "encoder must produce output")

	var got jsonSample
	require.NoError(t, jsonDecoder{}.Decode(&buf, &got))
	require.Equal(t, want, got, "decoded value must equal the encoded one")
}

// TestJSONEncoder_NoHTMLEscape verifies the SetEscapeHTML(false) delivery
// decision: '<', '>' and '&' must be emitted verbatim instead of being
// replaced by the \u003c / \u003e / \u0026 escape sequences.
func TestJSONEncoder_NoHTMLEscape(t *testing.T) {
	v := map[string]string{"q": "<a>&</a>"}

	var buf bytes.Buffer
	require.NoError(t, jsonEncoder{}.Encode(&buf, v))
	out := buf.String()

	require.Contains(t, out, "<a>&</a>", "HTML characters must stay verbatim")
	require.NotContains(t, out, `\u003c`, "'<' must not be escaped")
	require.NotContains(t, out, `\u003e`, "'>' must not be escaped")
	require.NotContains(t, out, `\u0026`, "'&' must not be escaped")
}

// TestJSONEncoder_Idempotent verifies the Encoder contract from 11-api §6:
// encoding MUST be idempotent (each retry attempt re-encodes the same value)
// and MUST NOT modify v. Repeated Encode calls must yield identical bytes.
func TestJSONEncoder_Idempotent(t *testing.T) {
	v := newJSONSample()
	enc := jsonEncoder{}

	var b1, b2 bytes.Buffer
	require.NoError(t, enc.Encode(&b1, v))
	require.NoError(t, enc.Encode(&b2, v))

	require.NotZero(t, b1.Len())
	require.Equal(t, b1.Bytes(), b2.Bytes(), "re-encoding the same value must be byte-identical")
	require.Equal(t, newJSONSample(), v, "Encode must not modify the input value")
}

// TestJSONCodec_ErrorPaths verifies that codec failures surface as errors
// instead of being swallowed: an unmarshalable Go value must fail Encode and
// malformed input must fail Decode (11-api §6: Encode/Decode return error).
func TestJSONCodec_ErrorPaths(t *testing.T) {
	var buf bytes.Buffer
	require.Error(t, jsonEncoder{}.Encode(&buf, make(chan int)),
		"unmarshalable value must fail encoding")

	var dst map[string]any
	require.Error(t, jsonDecoder{}.Decode(strings.NewReader(`{"broken":`), &dst),
		"malformed JSON must fail decoding")
}

// TestJSONCodec_DecodeBytes_RoundTrip verifies the O6 []byte fast path decodes
// a well-formed document identically to the Reader-based Decode: the built-in
// jsonDecoder implements bytesDecoder (json.Unmarshal), so decodeBody prefers
// DecodeBytes and skips the bytes.Reader + json.Decoder allocations.
func TestJSONCodec_DecodeBytes_RoundTrip(t *testing.T) {
	want := newJSONSample()

	var buf bytes.Buffer
	require.NoError(t, jsonEncoder{}.Encode(&buf, want))

	var got jsonSample
	require.NoError(t, jsonDecoder{}.DecodeBytes(buf.Bytes(), &got),
		"DecodeBytes must decode a well-formed document without error")
	require.Equal(t, want, got, "DecodeBytes result must equal the Reader-based Decode result")

	// jsonDecoder MUST satisfy the optional bytesDecoder interface (O6): the
	// compile-time check lives in codec_json.go; this asserts it at runtime too
	// so a regression that drops the method fails here with a clear message.
	var dec Decoder = jsonDecoder{}
	_, ok := dec.(bytesDecoder)
	require.True(t, ok, "jsonDecoder must implement bytesDecoder (O6 fast path)")
}

// TestJSONCodec_DecodeBytes_StricterThanDecode pins the O6 semantic ruling:
// json.Unmarshal (DecodeBytes) REJECTS trailing content after the single JSON
// value, whereas json.Decoder.Decode reads one value and silently ignores the
// tail. v1.0.0 is unreleased, so the engine adopts the stricter Unmarshal
// semantics for the built-in JSON codec; this test locks the difference so the
// behavior can never silently drift back.
func TestJSONCodec_DecodeBytes_StricterThanDecode(t *testing.T) {
	const docWithTrailing = `{"name":"gopher"} trailing-garbage`

	// The Reader-based Decode is lenient: it decodes the first value and
	// ignores the trailing garbage (historical json.Decoder behavior).
	var viaReader map[string]any
	require.NoError(t, jsonDecoder{}.Decode(strings.NewReader(docWithTrailing), &viaReader),
		"json.Decoder.Decode silently ignores trailing content (documented lenient baseline)")
	require.Equal(t, "gopher", viaReader["name"])

	// The []byte fast path is strict: trailing content is a parse error.
	var viaBytes map[string]any
	err := jsonDecoder{}.DecodeBytes([]byte(docWithTrailing), &viaBytes)
	require.Error(t, err, "json.Unmarshal MUST reject trailing content after the top-level value (O6 stricter semantics)")
	require.Contains(t, err.Error(), "after top-level value",
		"the error must be the json.Unmarshal trailing-content diagnostic")
}

// TestJSONCodec_DecodeBytes_EmptyErrors pins the empty-buffer behavior of the
// fast path: json.Unmarshal returns "unexpected end of JSON input" (an error),
// mirroring the io.EOF the Reader path returns. The engine never routes an
// empty body here (decodeFinalResponse skips len(body)==0), so this only
// documents the codec-level contract for direct callers.
func TestJSONCodec_DecodeBytes_EmptyErrors(t *testing.T) {
	var dst map[string]any
	require.Error(t, jsonDecoder{}.DecodeBytes(nil, &dst),
		"an empty buffer must fail decoding (unexpected end of JSON input)")
	require.Error(t, jsonDecoder{}.DecodeBytes([]byte("   "), &dst),
		"a whitespace-only buffer must fail decoding")
}
