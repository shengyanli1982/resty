package resty

import (
	"context"
	"net/http"
	"time"
)

// Response wraps an HTTP response and is read-only for its users (A4,
// 11-api §1): all access goes through getters. The sanctioned exceptions
// are engine-owned and hook-scoped: the engine closes the Body, stamps the
// buffering/decoding reports (truncated, decodeSkipped) while the attempt
// runs, and HK-002 OnAfterResponse hooks may replace the buffered body via
// SetBodyOverride before decoding (hook spec §3.2.2). The engine
// (middleware.go, task M1-09) constructs Response values via newResponse;
// hooks and users otherwise receive a read-only view so that one hook can
// never observe mutations by another.
//
// Every getter is nil-safe (A2, T-147): a nil *Response or a Response built
// without an underlying *http.Response (engine-level failure) returns the
// zero value of the return type instead of panicking, because getters are
// commonly called on error paths where a panic would mask the real error.
type Response struct {
	request     *Request       // back-reference to the originating request
	rawResponse *http.Response // underlying response (Body closed in buffered mode)
	body        []byte         // buffered response bytes (nil in streaming mode)
	receivedAt  time.Time      // moment the response headers were received
	// elapsed is the wall-clock duration of this attempt's RoundTrip — the
	// http.Client.Do call, from just before dispatch until the response
	// headers were received (receivedAt). The engine stamps it in
	// middleware.go right after the round trip returns, before HK-002 fires,
	// so OnAfterResponse hooks observe a settled value (hook spec §4.2.3
	// "本轮 RoundTrip 耗时"). Body-buffering time is deliberately excluded
	// (receivedAt contract). It stays 0 when the round trip produced no
	// usable response (engine-level failure). Read via Elapsed().
	elapsed time.Duration
	// truncated reports that the buffered body was cut to the client's
	// response body limit (hook spec §5.3, T-101; read via Truncated()).
	truncated bool
	// decodeSkipped reports that the HK-009 decode stage was skipped — no
	// target bound, empty buffered body or streaming mode (hook spec §4.1.1
	// HK-009, §6.3.5; read via DecodeSkipped()). HK-011 never fires when it
	// is set. Both flags are engine-written during the attempt, before the
	// Response reaches hooks or users.
	decodeSkipped bool
	// decoded reports that the HK-009 decode stage completed successfully
	// (hook spec §4.2.3, 11-api §4.3; M2-16-BUG-1/D-32). Until it is set,
	// Result()/Error() read nil even though the request may already carry
	// SetResult/SetError-bound targets: HK-002 fires strictly before the
	// decode stage and MUST observe nil slots ("此时 Result()/Error() 仍为
	// nil", 11-api §4.6 HK-002). The engine sets it right after a successful
	// decode, before HK-011 fires — HK-011 observes the filled slots
	// ("此时 resp.Result()/Error() 已填充", 11-api §4.6 HK-011). A failed
	// decode leaves it unset (the engine also resets the slot, so partial
	// data is never exposed — T-75), and a skipped decode (decodeSkipped)
	// never sets it.
	decoded bool
	// traceInfo is the immutable timing snapshot of the request (M3-01,
	// 13-obs §4, 11-api §4.4). The engine writes it once, after the attempt
	// completes and only when tracing was enabled via
	// (*Request).EnableTraceInfo (snapshot wiring: M3-05, middleware.go);
	// it stays zero-valued otherwise. Read via TraceInfo().
	traceInfo TraceInfo
	// heldCancel carries the request-context CancelFuncs transferred to a
	// streaming final response instead of being fired by the engine (P0
	// streaming-timeout fix; 12-perf §3.1 streaming row, 04-conv F08):
	// net/http binds RawBody readability to the LIVE wire request context,
	// so the per-attempt cancel (retry.go releaseAttemptCancel) and the
	// total-timeout cancel (middleware.go execute tail) are stored here and
	// fired together by the wrapped RawBody's Close (heldCancelBody). It
	// stays nil on every buffered-mode response and on streaming responses
	// discarded by the retry loop — those cancel immediately as before.
	heldCancel []context.CancelFunc
	err        error // engine-level error (not an HTTP status error)
}

// newResponse builds a *Response. It is unexported and reserved for the
// engine (middleware.go, task M1-09): users never construct a Response
// directly, and the value is read-only for them (A4, see the type GoDoc).
//
// Contract per 10-arch §4.3/§7:
//   - req is the originating *Request (reverse reference, may be nil only in
//     degenerate error paths).
//   - raw is the *http.Response from RoundTrip; nil when the round trip
//     failed before a response was received.
//   - body holds the buffered response bytes; it MUST be nil when the
//     request runs in streaming mode (SetDoNotParseResponse(true)), where
//     the engine neither buffers nor closes raw.Body.
//   - receivedAt is stamped by the engine when the response is received; the
//     caller passes it in so that buffering time is not counted.
//   - err carries the engine-level error (non-HTTP failure); HTTP status
//     errors are NOT stored here, they surface via IsError/StatusCode.
//
// The Response is heap-allocated per request and MUST NOT be pooled
// (12-perf §4: user-held lifetime is unbounded).
func newResponse(req *Request, raw *http.Response, body []byte, receivedAt time.Time, err error) *Response {
	return &Response{
		request:     req,
		rawResponse: raw,
		body:        body,
		receivedAt:  receivedAt,
		err:         err,
	}
}

// StatusCode returns the HTTP status code (e.g. 200). It returns 0 when the
// response or its underlying *http.Response is nil (A2).
func (resp *Response) StatusCode() int {
	if resp == nil || resp.rawResponse == nil {
		return 0
	}
	return resp.rawResponse.StatusCode
}

// Status returns the HTTP status line text (e.g. "200 OK"). It returns ""
// when the underlying *http.Response is nil (A2).
func (resp *Response) Status() string {
	if resp == nil || resp.rawResponse == nil {
		return ""
	}
	return resp.rawResponse.Status
}

// Proto returns the response protocol (e.g. "HTTP/1.1"). It returns "" when
// the underlying *http.Response is nil (A2).
func (resp *Response) Proto() string {
	if resp == nil || resp.rawResponse == nil {
		return ""
	}
	return resp.rawResponse.Proto
}

// Header returns the response headers. The map is a read-only view owned by
// the Response: callers MUST NOT modify it (A4). When the underlying
// *http.Response or its Header is nil, a non-nil empty http.Header is
// returned so that lookups are safe on error paths (11-api §4.1, T-147).
func (resp *Response) Header() http.Header {
	if resp == nil || resp.rawResponse == nil || resp.rawResponse.Header == nil {
		return make(http.Header)
	}
	return resp.rawResponse.Header
}

// Cookies returns the parsed Set-Cookie headers of the response. It returns
// nil when the underlying *http.Response is nil or sent no cookies (A2).
func (resp *Response) Cookies() []*http.Cookie {
	if resp == nil || resp.rawResponse == nil {
		return nil
	}
	return resp.rawResponse.Cookies()
}

// IsSuccess reports whether the response status is 2xx (11-api §4.1, T-148).
// A zero-value or nil Response returns false because status 0 is not 2xx
// (T-147).
func (resp *Response) IsSuccess() bool {
	code := resp.StatusCode()
	return code >= 200 && code <= 299
}

// IsError reports whether the response status is non-2xx (11-api §4.1: any
// status outside 200-299, including 3xx redirects that were not followed;
// T-149 pins 301/400/500 to true). A zero-value or nil Response returns
// true because status 0 is non-2xx: on engine-level failures callers should
// treat the response as erroneous.
func (resp *Response) IsError() bool {
	return !resp.IsSuccess()
}

// Request returns the *Request that produced this response (reverse
// reference). It returns nil for a nil Response or when the engine built the
// Response without a request context (A2).
func (resp *Response) Request() *Request {
	if resp == nil {
		return nil
	}
	return resp.request
}

// RawResponse returns the underlying *http.Response for advanced inspection
// (e.g. TLS state, connection metadata). The value is read-only (A4):
// callers MUST NOT modify it and MUST NOT close or read its Body directly —
// Body lifecycle belongs to the engine in buffered mode and to the user via
// RawBody in streaming mode. It returns nil when no response was received
// (A2).
func (resp *Response) RawResponse() *http.Response {
	if resp == nil {
		return nil
	}
	return resp.rawResponse
}

// ReceivedAt returns the moment the response was received by the engine.
// It returns the zero time.Time for a nil Response (A2).
func (resp *Response) ReceivedAt() time.Time {
	if resp == nil {
		return time.Time{}
	}
	return resp.receivedAt
}

// Elapsed returns the wall-clock duration of this attempt's RoundTrip — the
// time the underlying http.Client.Do call took, measured from just before
// dispatch until the response headers were received (hook spec §4.2.3
// "本轮 RoundTrip 耗时"). Body-buffering time is NOT counted (receivedAt
// contract). On a retried request it reflects the final attempt's round trip,
// matching the per-attempt ReceivedAt/TraceInfo caliber. It returns 0 for a
// nil Response (A2) and for engine-level failures where the round trip
// produced no usable response. Elapsed is set by the engine before HK-002
// OnAfterResponse fires, so latency-observing hooks (UC-02/UC-03) read a
// settled value.
func (resp *Response) Elapsed() time.Duration {
	if resp == nil {
		return 0
	}
	return resp.elapsed
}

// Result returns the decoded value of the object injected via
// (*Request).SetResult: the actual dynamic type is the pointer the user
// passed to SetResult, filled in place by the response decoder (11-api §4.3).
// The slot is exposed lazily (M2-16-BUG-1/D-32): Result reads nil until the
// HK-009 decode stage completed successfully, so HK-002 hooks — which fire
// strictly before decoding — always observe nil (hook spec §4.2.3, 11-api
// §4.6). It also returns nil when SetResult was never called, when the
// request ran in streaming mode (no decoding), when decoding was skipped
// (empty body), or when decoding failed (the engine resets the slot —
// partial data is never exposed, T-75). Result is nil-safe (A2).
func (resp *Response) Result() any {
	if resp == nil || resp.request == nil || !resp.decoded {
		return nil
	}
	return resp.request.result
}

// Error returns the decoded value of the object injected via
// (*Request).SetError, filled in place by the decoder for non-2xx responses
// (11-api §4.3). The slot is exposed lazily (M2-16-BUG-1/D-32): Error reads
// nil until the HK-009 decode stage completed successfully, so HK-002 hooks
// — which fire strictly before decoding — always observe nil (hook spec
// §4.2.3, 11-api §4.6). It also returns nil when SetError was never called,
// when the response is not an error, when the request ran in streaming mode,
// when decoding was skipped (empty body), or when decoding failed. Error is
// nil-safe (A2).
func (resp *Response) Error() any {
	if resp == nil || resp.request == nil || !resp.decoded {
		return nil
	}
	return resp.request.error_
}

// DecodeSkipped reports whether the engine skipped the HK-009 decode stage
// for this response: no decode target was bound (neither SetResult nor
// SetError applies), the buffered body was empty, or the request ran in
// streaming mode (hook spec §4.1.1 HK-009 "未绑定目标"/"空 Body", §5.1.2
// step 14b, §6.3.5). HK-011 OnAfterDecode never fires on a skipped decode
// (§4.1.1 HK-011). The getter form (instead of the spec's field notation
// resp.DecodeSkipped) keeps the A4 read-only style, per Orchestrator ruling
// D-26. DecodeSkipped is nil-safe (A2).
func (resp *Response) DecodeSkipped() bool {
	if resp == nil {
		return false
	}
	return resp.decodeSkipped
}

// TraceInfo returns the per-request timing snapshot (value copy, immutable)
// collected through net/http/httptrace (11-api §4.4, 13-obs §4). Fields are
// non-zero only when the request enabled tracing via
// (*Request).EnableTraceInfo; otherwise the zero TraceInfo is returned. On
// retried requests the snapshot reflects the final attempt (13-obs §4.2).
// The returned value is detached from the Response: mutating it never
// affects subsequent TraceInfo calls (T-137). TraceInfo is nil-safe (A2): a
// nil Response returns the zero value.
func (resp *Response) TraceInfo() TraceInfo {
	if resp == nil {
		return TraceInfo{}
	}
	return resp.traceInfo
}
