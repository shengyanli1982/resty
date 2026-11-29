package resty

import (
	"errors"
	"fmt"
)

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

// HookError wraps an error returned by a pipeline hook (HK-001/HK-002/HK-010
// short-circuit) or a panic recovered from one (11-api §7.3, hook spec B.8).
// It carries the full extension-point context — which hook, which registered
// instance, at which level — so callers can locate the failing hook without
// parsing messages:
//
//	var hookErr *resty.HookError
//	if errors.As(err, &hookErr) && hookErr.Panicked {
//		// hook hookErr.HookID (e.g. "HK-001") instance hookErr.Index panicked
//	}
//
// Unwrap returns Err, so errors.Is keeps reaching the original error through
// the chain (e.g. a sentinel a hook returned directly). Event-style hooks
// (HK-003/HK-005/HK-006/HK-011) never produce a HookError: their panics are
// recovered, reported to HK-006 and swallowed (hook spec §4.3.3).
type HookError struct {
	// HookID is the hook point identifier, one of the HookIDXxx constants
	// from hook.go ("HK-001" … "HK-011").
	HookID string
	// HookName is the human-readable hook name, e.g. "OnBeforeRequest".
	HookName string
	// Index is the logical global index of the failing hook across the
	// segmented iteration (clientLen + requestIdx), identical to the index
	// it would have in a merged Client+Request slice (T-60).
	Index int
	// Level is the registration level of the failing hook: "client" or
	// "request" ("plugin:<name>" is reserved for the plugin system).
	Level string
	// Panicked is true when the error was produced by recovering a panic
	// inside the hook; false when the hook returned Err directly.
	Panicked bool
	// Err is the original error returned by the hook; when Panicked it is
	// fmt.Errorf("panic: %v", recovered) wrapping the raw recover() value
	// (hook spec B.8).
	Err error
}

// Error implements the error interface, rendering the hook name, ID and
// global index (hook spec B.8), e.g.
// `resty: panic in OnBeforeRequest[HK-001:2]: panic: boom` or
// `resty: OnAfterResponse[HK-002:0]: resty: sentinel`.
func (e *HookError) Error() string {
	if e.Panicked {
		return fmt.Sprintf("resty: panic in %s[%s:%d]: %v", e.HookName, e.HookID, e.Index, e.Err)
	}
	return fmt.Sprintf("resty: %s[%s:%d]: %v", e.HookName, e.HookID, e.Index, e.Err)
}

// Unwrap returns the underlying error, preserving the errors.Is/errors.As
// chain (hook spec B.8: Unwrap MUST return the original error).
func (e *HookError) Unwrap() error { return e.Err }
