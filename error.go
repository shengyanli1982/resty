package resty

import "errors"

// Sentinel errors returned by the resty engine. Callers MUST compare them
// with errors.Is; the engine MAY wrap them with %w, which errors.Is
// transparently unwraps.
//
// Wrap rules (11-api-design.md §7.4):
//
//  1. The engine wraps underlying errors (network, encode/decode) with %w so
//     that errors.Is/errors.As chains are preserved.
//  2. Hook short-circuit errors are wrapped as *HookError (carrying
//     HookID/Index/Level context). The *HookError type is added in milestone
//     M2 (task M2-03).
//  3. Codec failures are wrapped as *CodecError (carrying Op/ContentType);
//     see error_codec.go.
//  4. The err passed to an HK-003 OnError hook is the final (already
//     wrapped) error; hooks MUST NOT modify it (void semantics).
var (
	// ErrCodecNotFound reports that no codec is registered for the
	// normalized content type. It is typically carried as the Err field of
	// a *CodecError with NotFound set to true.
	ErrCodecNotFound = errors.New("resty: codec not found for content type")

	// ErrEncoderNotFound reports that no Encoder is registered for the
	// request content type (routing rule C3: short-circuit, never fall
	// back silently).
	ErrEncoderNotFound = errors.New("resty: encoder not found for content type")

	// ErrDecoderNotFound reports that no Decoder is registered for the
	// response content type (routing rule C4: short-circuit, never skip
	// decoding silently).
	ErrDecoderNotFound = errors.New("resty: decoder not found for content type")

	// ErrBodyStreamNoRetry reports that a request with a non-replayable
	// streaming body (see (*Request).SetBodyStream) was configured with a
	// positive retry count. Defined in M1 as a placeholder; returned by the
	// retry engine in M2 (task M2-07).
	ErrBodyStreamNoRetry = errors.New("resty: body stream does not support retry")

	// ErrClientClosed reports that a request was issued after (*Client).Close
	// was called. Defined in M1 as a placeholder; returned by the client in
	// M3 (task M3-04).
	ErrClientClosed = errors.New("resty: client is closed")

	// ErrRetryExhausted marks that all retry attempts have been consumed
	// without success. Defined in M1 as a placeholder; returned by the retry
	// engine in M2 (task M2-07).
	ErrRetryExhausted = errors.New("resty: retry attempts exhausted")
)
