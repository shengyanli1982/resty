package resty

import "io"

// Encoder encodes a Go value and writes it to an io.Writer (HK-008).
//
// Implementations MUST be safe for concurrent use (multiple requests share
// the same instance), MUST be idempotent (every retry attempt re-encodes the
// same v), MUST NOT modify v, and MUST NOT perform I/O outside Encode.
//
// Encode returns the raw encoding error; the engine wraps codec failures as
// *CodecError (see error_codec.go) carrying the Op/ContentType context.
type Encoder interface {
	Encode(w io.Writer, v any) error
}

// Decoder decodes a Go value from an io.Reader (HK-009).
//
// Preconditions at call time: the response body is already buffered and the
// original http.Response.Body is closed.
//
// Implementations MUST be safe for concurrent use and MUST NOT modify the
// Response (writing into v is the only output).
//
// Decode returns the raw decoding error; the engine wraps codec failures as
// *CodecError (see error_codec.go) carrying the Op/ContentType context.
type Decoder interface {
	Decode(r io.Reader, v any) error
}

// bytesDecoder is an OPTIONAL interface a Decoder MAY implement to decode
// straight from a buffered []byte instead of an io.Reader (decision O6).
// decodeBody type-asserts the looked-up Decoder against it: on a hit the body
// slice is passed directly (no bytes.Reader wrapper, no json.Decoder, no
// internal read buffer — roughly three fewer allocations per decode); on a
// miss the engine falls back to the Reader-based Decode path unchanged.
//
// The interface TYPE is unexported to keep the public API surface minimal,
// but the METHOD name is exported so a third-party Decoder can opt in purely
// structurally (the idiomatic Go optional-interface pattern, cf. http.Flusher
// / http.Hijacker). A Decoder that does not implement DecodeBytes is
// completely unaffected — the fallback is byte-for-byte the historical path.
//
// Contract: DecodeBytes MUST decode exactly one document from body into v and
// return the raw decoding error (the engine wraps it as *CodecError). Because
// it sees the whole buffer at once, an implementation is free to be STRICTER
// than the streaming Decode — the built-in jsonDecoder (json.Unmarshal) rejects
// trailing content after the single JSON value, whereas json.Decoder.Decode
// would silently ignore it (see codec_json.go). The engine enforces NO
// equivalence between the two paths: a third-party Decoder implementing both
// Decode and DecodeBytes owns their semantic relationship — the built-in
// divergence is a deliberate ruling (codec_json.go), not a contract violation.
type bytesDecoder interface {
	DecodeBytes(body []byte, v any) error
}

// EncoderFunc adapts an ordinary function to the Encoder interface,
// mirroring net/http.HandlerFunc.
type EncoderFunc func(w io.Writer, v any) error

// DecoderFunc adapts an ordinary function to the Decoder interface,
// mirroring net/http.HandlerFunc.
type DecoderFunc func(r io.Reader, v any) error

// Encode implements Encoder by calling f(w, v).
func (f EncoderFunc) Encode(w io.Writer, v any) error { return f(w, v) }

// Decode implements Decoder by calling f(r, v).
func (f DecoderFunc) Decode(r io.Reader, v any) error { return f(r, v) }
