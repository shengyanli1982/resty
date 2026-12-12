package resty

import (
	"encoding/json"
	"io"
)

// Compile-time interface satisfaction checks.
var (
	_ Encoder      = jsonEncoder{}
	_ Decoder      = jsonDecoder{}
	_ bytesDecoder = jsonDecoder{} // O6: jsonDecoder opts into the []byte fast path
)

// jsonEncoder is the built-in JSON Encoder registered by New for the
// "application/json" content type (CFG-004). It is backed by encoding/json
// (frozen decision, 10-architecture.md §4.5 P1: no sonic/jsoniter) with
// HTML escaping disabled, so '<', '>' and '&' are emitted verbatim instead
// of being replaced by \u003c, \u003e and \u0026.
//
// The type is stateless (empty struct, a fresh json.Encoder per call), hence
// safe for concurrent use by multiple requests and idempotent across retry
// attempts, as required by the Encoder contract.
type jsonEncoder struct{}

// Encode implements Encoder. It writes the JSON encoding of v to w followed
// by a newline (json.Encoder semantics). Errors are returned unwrapped; the
// engine wraps them as *CodecError with the Op/ContentType context.
func (jsonEncoder) Encode(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}

// jsonDecoder is the built-in JSON Decoder registered by New for the
// "application/json" content type (CFG-004). It is backed by encoding/json
// (frozen decision, 10-architecture.md §4.5 P1: no sonic/jsoniter).
//
// The type is stateless (empty struct, a fresh json.Decoder per call), hence
// safe for concurrent use, as required by the Decoder contract.
type jsonDecoder struct{}

// Decode implements Decoder. It reads one JSON value from r and stores it in
// v. Errors are returned unwrapped (including io.EOF for an empty reader;
// whether to decode at all is an engine-level decision); the engine wraps
// them as *CodecError with the Op/ContentType context.
func (jsonDecoder) Decode(r io.Reader, v any) error {
	return json.NewDecoder(r).Decode(v)
}

// DecodeBytes implements the optional bytesDecoder interface (O6). It decodes
// the buffered body directly with json.Unmarshal, skipping the bytes.Reader +
// json.Decoder + internal read buffer that the Reader-based Decode allocates
// (roughly three fewer allocations per decode). decodeBody prefers this path
// via a type assertion; the Reader-based Decode stays as the fallback for
// third-party Decoders that do not implement bytesDecoder.
//
// Semantics note (batch-E O6 ruling): json.Unmarshal is STRICTER than Decode's
// json.Decoder — it rejects trailing content after the single JSON value
// ("invalid character ... after top-level value"), whereas json.Decoder.Decode
// reads one value and silently ignores whatever follows. The engine adopts the
// stricter Unmarshal semantics for the built-in JSON codec; v1.0.0 is
// unreleased, so there is no compatibility surface to preserve. For a single
// well-formed document (with optional trailing whitespace) the two paths are
// identical. Errors are returned unwrapped; the engine wraps them as
// *CodecError with the Op/ContentType context.
func (jsonDecoder) DecodeBytes(body []byte, v any) error {
	return json.Unmarshal(body, v)
}
