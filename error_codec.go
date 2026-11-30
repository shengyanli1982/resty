package resty

// CodecError reports a codec failure for HK-008 (request encoding) or
// HK-009 (response decoding): registry miss, error returned by the codec, or
// a panic recovered from codec code.
//
// Callers extract it with errors.As and inspect the fields to distinguish a
// registry miss (NotFound) from a codec execution failure (Err set, NotFound
// false):
//
//	var codecErr *resty.CodecError
//	if errors.As(err, &codecErr) && codecErr.NotFound {
//		// no encoder/decoder registered for codecErr.ContentType
//	}
//
// Unwrap returns Err, so errors.Is keeps working through the chain: a
// registry miss matches both the operation-specific sentinel
// (resty.ErrEncoderNotFound for Op "encode", resty.ErrDecoderNotFound for Op
// "decode") and, via the umbrella relationship in error.go, the generic
// resty.ErrCodecNotFound.
type CodecError struct {
	// Op is the failed operation: "encode" or "decode".
	Op string
	// ContentType is the normalized (mime.ParseMediaType + lower-cased)
	// registry lookup key.
	ContentType string
	// NotFound is true when the registry lookup missed; the engine then
	// short-circuits instead of falling back silently.
	NotFound bool
	// Panicked is true when the error was produced by recovering from a
	// panic inside codec code.
	Panicked bool
	// Err is the underlying error. On a registry miss it is the
	// operation-specific ErrEncoderNotFound (Op "encode") or
	// ErrDecoderNotFound (Op "decode"), both of which also match the generic
	// ErrCodecNotFound through errors.Is (error.go umbrella).
	Err error
}

// Error implements the error interface. It renders the "resty: " package
// prefix — shared with HookError and every sentinel so ALL engine-produced
// errors are filterable by prefix in logs and error aggregation (P2-4) —
// followed by the operation, the content-type key and the underlying error,
// e.g.
// `resty: decode codec [application/xml]: resty: decoder not found for content type`.
// Per the design contract Err is always set when a *CodecError is
// constructed, so no nil handling is performed here.
func (e *CodecError) Error() string {
	return "resty: " + e.Op + " codec [" + e.ContentType + "]: " + e.Err.Error()
}

// Unwrap returns the underlying error, preserving the errors.Is/errors.As
// chain.
func (e *CodecError) Unwrap() error { return e.Err }
