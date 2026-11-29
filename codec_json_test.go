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
