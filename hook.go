package resty

import (
	"context"
	"net/http"
)

// Hook point identifiers (hook spec §4.1 Hook Catalog, §6.2). Every hook
// point owns a fixed ID; implementations MUST use these values in error
// information (*HookError.HookID) and in structured logs (the hook_id key,
// 13-obs §2). HK-008/HK-009 are the codec extension points realized by the
// Encoder/Decoder interfaces in codec.go, not by function types.
const (
	HookIDOnBeforeRequest = "HK-001" // RequestHook
	HookIDOnAfterResponse = "HK-002" // ResponseHook
	HookIDOnError         = "HK-003" // ErrorHook
	HookIDRetryCondition  = "HK-004" // RetryConditionFunc
	HookIDOnRetry         = "HK-005" // RetryHook
	HookIDOnPanic         = "HK-006" // PanicHook
	HookIDWrapTransport   = "HK-007" // TransportWrapper
	HookIDRequestEncoder  = "HK-008" // Encoder (codec.go)
	HookIDResponseDecoder = "HK-009" // Decoder (codec.go)
	HookIDOnRequestBuilt  = "HK-010" // RawRequestHook
	HookIDOnAfterDecode   = "HK-011" // AfterDecodeHook
)

// RequestHook is the HK-001 OnBeforeRequest hook, called on every attempt
// after body encoding (HK-008) and before the *http.Request is finalized
// (inside the retry loop). Returning a non-nil error short-circuits the
// request chain and triggers HK-003. The hook never receives the *Client;
// because it may run several times for one logical request, mutations of the
// *Request are re-applied per attempt (hook spec §4.1.1 HK-001).
type RequestHook func(ctx context.Context, req *Request) error

// ResponseHook is the HK-002 OnAfterResponse hook, called after the response
// body has been fully buffered and before decoding (HK-009). resp is
// guaranteed non-nil while resp.Result() and resp.Error() are still nil at
// this point. Returning a non-nil error short-circuits: that error becomes
// the final error and triggers HK-003. Dispatched in reverse registration
// order by default (escape hatch SetReverseResponseHooks, hook spec §4.1.1
// HK-002).
type ResponseHook func(ctx context.Context, req *Request, resp *Response) error

// ErrorHook is the HK-003 OnError hook, called exactly once when the request
// finally fails (transport error with retries exhausted, ctx cancellation,
// pipeline short-circuit, codec failure, or errorOnNon2xx). resp may be nil
// (network errors, cancellation, HK-001 short-circuit) and err is guaranteed
// non-nil. The hook returns void and MUST NOT influence the final error
// (hook spec §4.1.1 HK-003).
type ErrorHook func(ctx context.Context, req *Request, resp *Response, err error)

// RetryConditionFunc is the HK-004 RetryCondition predicate, called after
// every attempt that produced a response or an error — at least one of resp
// and err is non-nil (engine guarantee) — to decide whether to retry.
// Multiple conditions OR-reduce and the engine may early-exit after the
// first true; SetRetryConditionExhaustive(true) forces full evaluation.
// Implementations MUST be pure decisions: no I/O, no argument mutation, no
// sleeping. A panicking condition counts as false (hook spec §4.1.1 HK-004).
type RetryConditionFunc func(ctx context.Context, req *Request, resp *Response, err error) bool

// RetryHook is the HK-005 OnRetry hook, called after a retry has been
// decided and the backoff wait has completed, before the next attempt's
// HK-008/HK-001. attempt is the number of completed attempts (1 before the
// first retry). The hook is NOT called when ctx is canceled during the
// backoff wait (hook spec §4.1.1 HK-005).
type RetryHook func(ctx context.Context, req *Request, resp *Response, err error, attempt int)

// PanicHook is the HK-006 OnPanic hook, called when any Layer 1 hook or
// built-in middleware panics and the engine recovers. Registration is
// Client-level only; req may be nil and recovered carries the raw recover()
// value unwrapped. A panic inside this hook is recovered a second time and
// swallowed — it never recurses (hook spec §4.1.1 HK-006).
type PanicHook func(ctx context.Context, req *Request, recovered any)

// TransportWrapper is the HK-007 WrapTransport interceptor (Layer 2),
// applied once when the transport chain is built: it wraps the base
// RoundTripper into a new one, composing as W1(W2(W3(base))) with the
// first-registered wrapper outermost. It MUST return non-nil (a nil result
// is ignored and logged) and MUST honor the http.RoundTripper contract:
// never modify the incoming *http.Request (use req.Clone(req.Context()))
// and take care of resp.Body ownership. Registration after the chain is
// frozen has no effect. Panics inside a wrapper MUST be recovered by the
// wrapper itself and do not trigger HK-006 (hook spec §4.1.1 HK-007).
type TransportWrapper func(rt http.RoundTripper) http.RoundTripper

// RawRequestHook is the HK-010 OnRequestBuilt hook (wire escape hatch),
// called after the *http.Request is fully built (headers merged, Body and
// GetBody ready) and before RoundTrip, on every attempt, right after HK-001.
// It deliberately receives neither the resty *Request nor the *Client
// (enforced layering). Mutations take effect as-is; when replacing
// httpReq.Body the hook MUST keep GetBody and ContentLength in sync,
// otherwise the engine disables retries for this request.
//
// Resource responsibility transfer (hook spec §5.4.3): body ownership —
// the original AND any hook-installed replacement — belongs to the engine,
// which closes it on every completion/abort and pre-RoundTrip
// short-circuit path. The hook MUST NOT close httpReq.Body itself.
// Returning a non-nil error short-circuits and triggers HK-003
// (hook spec §4.1.1 HK-010).
type RawRequestHook func(ctx context.Context, httpReq *http.Request) error

// AfterDecodeHook is the HK-011 OnAfterDecode hook, called after the HK-009
// ResponseDecoder finished and before the response is returned to the
// caller; it is NOT called when decoding was skipped. On success result is
// the decoded value (the target bound via SetResult/SetError) and err is
// nil; on failure result is nil and err is the decode error (typically
// *CodecError), after which the engine still short-circuits through HK-003.
// Event-style and void: it MUST NOT influence the main flow nor modify the
// *Response or the decoded value (read-only observation). Dispatched in
// reverse registration order, controlled by SetReverseResponseHooks
// (hook spec §4.1.1 HK-011, appendix B.16).
type AfterDecodeHook func(ctx context.Context, req *Request, resp *Response, result any, err error)
