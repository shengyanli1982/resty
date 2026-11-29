package resty

import (
	"encoding/json"
	"io"
)

// Compile-time interface satisfaction checks.
var (
	_ Encoder = jsonEncoder{}
	_ Decoder = jsonDecoder{}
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
