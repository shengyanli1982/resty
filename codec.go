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
