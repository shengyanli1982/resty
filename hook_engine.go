package resty

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

// Hook dispatch engine (10-arch §4.4, 12-perf §4, hook spec §4/§5.1).
//
// Design invariants enforced by every dispatcher in this file:
//
//   - Zero-hook fast path: when both the Client-level and the Request-level
//     slice are empty the dispatcher returns after two length checks — no
//     defer, no closure, no iterator (12-perf §1.2/§4.1, T-19).
//   - Segmented iteration: the Client-level slice and the Request-level slice
//     are two read-only segments walked one after the other; they are NEVER
//     merged or copied per request (12-perf §4.2, T-59).
//   - Ordering (10-arch §8.3, T-01/T-02/T-03): pre-hooks (HK-001, HK-010)
//     run in registration order client→request; post-hooks (HK-002, HK-011)
//     run in reverse order request→client by default, switched to forward
//     order by SetReverseResponseHooks(false).
//   - HookError.Index is the logical global index of the segmented iteration
//     (clientLen + requestIdx), identical to a merged-slice index (T-60).
//   - Pipeline hooks (HK-001/HK-010/HK-002) short-circuit: a returned error
//     is wrapped as *HookError{Panicked:false} (11-api §7.4 rule 2, T-04) and
//     a panic is recovered into *HookError{Panicked:true} plus one HK-006
//     notification (T-12, T-61/T-62).
//   - Event hooks (HK-003/HK-005/HK-006/HK-011) are void: a panic inside one
//     of them is recovered, reported through HK-006 (except HK-006 itself,
//     whose guard is second-level and non-recursive) and the remaining hooks
//     of the same point still run (hook spec §4.1.1, T-06/T-13).
//   - Cancellation: the engine checks ctx.Err() before every pipeline hook
//     call and skips the remaining hooks on cancellation, returning the raw
//     context error (hook spec §5.1.1, T-20/T-64). Event dispatchers
//     deliberately do NOT check ctx: HK-003 must fire exactly on the
//     cancellation path (hook spec §4.1.1 HK-003 trigger condition b, T-35).
//   - Hot-path budget (12-perf §4.4, G-08): no reflection, no interface
//     boxing, no fmt, no locks and no map lookups on the dispatch path.
//     time.Now is read ONLY while SetSlowHookThreshold is explicitly enabled
//     — the single sanctioned exception (12-perf §4.4, hook spec §5.5.3);
//     the M3-05 observation helpers (hookTimerStart/observeHookDispatch)
//     stay level-gated before any parameter construction (13-obs §2.4) so
//     the zero-configuration dispatch allocates nothing. fmt.Errorf and
//     *HookError construction happen only on the error/panic branches, which
//     are cold by definition.

// hookNameForID maps a hook point ID (the HookIDXxx constants of hook.go) to
// the human-readable hook name stored in HookError.HookName (11-api §7.3) and
// in the hook_name log field (13-obs §2.3). It runs only while constructing a
// *HookError or a log line — i.e. on the error/panic cold path or behind a
// level gate, never during an ungated successful dispatch; a switch keeps the
// lookup free of maps (G-08). Unknown IDs fall back to the ID itself so
// HookName is never empty.
func hookNameForID(hookID string) string {
	switch hookID {
	case HookIDOnBeforeRequest:
		return "OnBeforeRequest"
	case HookIDOnAfterResponse:
		return "OnAfterResponse"
	case HookIDOnRequestBuilt:
		return "OnRequestBuilt"
	case HookIDOnAfterDecode:
		return "OnAfterDecode"
	case HookIDOnError:
		return "OnError"
	case HookIDOnRetry:
		return "OnRetry"
	case HookIDOnPanic:
		return "OnPanic"
	default:
		return hookID
	}
}

// hookTimerStart returns the start timestamp of one hook dispatch
// observation (M3-05 slow-hook warning). time.Now is read ONLY while the
// slow-hook threshold is explicitly enabled via SetSlowHookThreshold — the
// single sanctioned exception to the dispatch-path timing ban (12-perf §4.4,
// hook spec §5.5.3: "计时 MUST 仅在显式开启 SetSlowHookThreshold … 时执行；
// 默认关闭"). The default zero threshold returns the zero Time, so an
// unconfigured client never pays a clock read (G-08).
func (c *Client) hookTimerStart() time.Time {
	if c.slowHookThreshold > 0 {
		return time.Now()
	}
	return time.Time{}
}

// observeHookDispatch closes the observation of one hook dispatch (M3-05):
//
//   - the V(1) slow-hook warning when timing is active and the dispatch
//     exceeded SetSlowHookThreshold (hook spec §5.2.1/§8.1.2: a slow hook is
//     a V(1) "值得注意的异常/降级" event, NOT an Error — the request itself
//     did not fail);
//   - the V(2) "hook dispatched" trace line (13-obs §2.2 V(2) row), carrying
//     duration_us only while timing is active — without the threshold there
//     is no sanctioned clock read to measure it (12-perf §4.4).
//
// Both lines are level-gated BEFORE any parameter construction (13-obs §2.4)
// and every field name comes from the §2.3 whitelist. A zero-configuration
// client (discard logger, threshold 0) pays a few scalar checks and
// allocates nothing, preserving the zero-hook dispatch redline (B6, G-08).
func (c *Client) observeHookDispatch(start time.Time, hookID string, index int, level string) {
	timed := !start.IsZero()
	var elapsed time.Duration
	if timed {
		elapsed = time.Since(start)
		if elapsed > c.slowHookThreshold && c.logger.V(1).Enabled() {
			c.logger.V(1).Info("slow hook detected",
				"hook_id", hookID,
				"hook_name", hookNameForID(hookID),
				"level", level,
				"index", index,
				"duration_ms", float64(elapsed.Microseconds())/1000.0)
		}
	}
	if v2 := c.logger.V(2); v2.Enabled() {
		if timed {
			v2.Info("hook dispatched",
				"hook_id", hookID,
				"hook_name", hookNameForID(hookID),
				"level", level,
				"index", index,
				"duration_us", float64(elapsed.Microseconds()))
		} else {
			v2.Info("hook dispatched",
				"hook_id", hookID,
				"hook_name", hookNameForID(hookID),
				"level", level,
				"index", index)
		}
	}
}

// logHookPanic emits the Error line of the hook panic path (hook spec §5.1.2
// PANIC PATH: after HK-006 ran, logr.Error with the hook coordinates; 13-obs
// §2.2 "Hook panic" — this is the M2-03 deferred log item). Sink-gated per
// §2.1; field names per the §2.3 whitelist — the recovered value travels
// inside the err argument (the *HookError wrap on pipeline hooks, a plain
// fmt wrap on the void event hooks), so no non-whitelisted kv key is needed.
// Cold path by definition: recovered panics only.
func (c *Client) logHookPanic(err error, hookID string, index int, level string) {
	if c.logger.GetSink() != nil {
		c.logger.Error(err, "resty: hook panic",
			"hook_id", hookID,
			"hook_name", hookNameForID(hookID),
			"level", level,
			"index", index)
	}
}

// dispatchRequestHooks runs the HK-001 OnBeforeRequest chain, forward
// (registration order): Client-level segment first, then Request-level
// (10-arch §4.4, T-01). The first non-nil result short-circuits the chain
// and is returned to the caller, which fires HK-003 and aborts the attempt
// (hook spec §5.1.2 step 7). On ctx cancellation the remaining hooks are
// skipped and the raw ctx.Err() is returned (T-20).
func (c *Client) dispatchRequestHooks(ctx context.Context, req *Request) error {
	ch := c.onBeforeRequest
	rh := req.reqOnBeforeRequest
	// Zero-hook fast path: two len checks and a return — no defer, no
	// closure, no iterator (12-perf §4.1).
	if len(ch) == 0 && len(rh) == 0 {
		return nil
	}
	// Segment 1: Client-level hooks, registration order.
	for i, h := range ch {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.safeCallRequestHook(ctx, h, req, HookIDOnBeforeRequest, i, "client"); err != nil {
			return err
		}
	}
	// Segment 2: Request-level hooks; Index is the logical global index
	// (clientLen + requestIdx, T-60).
	for j, h := range rh {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.safeCallRequestHook(ctx, h, req, HookIDOnBeforeRequest, len(ch)+j, "request"); err != nil {
			return err
		}
	}
	return nil
}

// dispatchRawRequestHooks runs the HK-010 OnRequestBuilt chain on the fully
// built native request, forward (registration order): Client-level segment
// first, then Request-level (hook spec §4.1.1 HK-010, §5.1.2 step 9). The
// hooks see only the *http.Request (enforced layering); req is carried along
// solely so a panic can be reported to HK-006 with request context.
// Short-circuit and cancellation semantics match dispatchRequestHooks. The
// caller owns the wire-exit duties on short-circuit (close httpReq.Body,
// discard the request — hook spec §5.1.2 step 9, §5.4.3); this function
// only dispatches.
func (c *Client) dispatchRawRequestHooks(ctx context.Context, req *Request, httpReq *http.Request) error {
	ch := c.onRequestBuilt
	rh := req.reqOnRequestBuilt
	if len(ch) == 0 && len(rh) == 0 {
		return nil // zero-hook fast path
	}
	// Segment 1: Client-level hooks, registration order.
	for i, h := range ch {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.safeCallRawRequestHook(ctx, h, httpReq, req, HookIDOnRequestBuilt, i, "client"); err != nil {
			return err
		}
	}
	// Segment 2: Request-level hooks, logical global Index (T-60).
	for j, h := range rh {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.safeCallRawRequestHook(ctx, h, httpReq, req, HookIDOnRequestBuilt, len(ch)+j, "request"); err != nil {
			return err
		}
	}
	return nil
}

// dispatchResponseHooks runs the HK-002 OnAfterResponse chain after the body
// has been buffered and before decoding (hook spec §5.1.2 step 11). Default
// order is reverse (onion symmetry with HK-001, T-02/T-03): Request-level
// reversed first, then Client-level reversed (D-18: the reverse branch reads
// req.reqOnAfterResponse). SetReverseResponseHooks(false) switches to the
// forward escape-hatch order Client→Request (10-arch §4.4). The first non-nil
// result short-circuits and becomes the final error via the caller (HK-003
// fires with a non-nil resp, T-05); ctx cancellation skips the remaining
// hooks and returns the raw ctx.Err().
func (c *Client) dispatchResponseHooks(ctx context.Context, req *Request, resp *Response) error {
	ch := c.onAfterResponse
	rh := req.reqOnAfterResponse
	if len(ch) == 0 && len(rh) == 0 {
		return nil // zero-hook fast path
	}
	if c.reverseResponseHooks {
		// Reverse: Request-level segment first (innermost of the onion),
		// each segment walked back to front. Index stays the logical global
		// index (clientLen + requestIdx, T-60), independent of walk order.
		for j := len(rh) - 1; j >= 0; j-- {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := c.safeCallResponseHook(ctx, rh[j], req, resp, HookIDOnAfterResponse, len(ch)+j, "request"); err != nil {
				return err
			}
		}
		for i := len(ch) - 1; i >= 0; i-- {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := c.safeCallResponseHook(ctx, ch[i], req, resp, HookIDOnAfterResponse, i, "client"); err != nil {
				return err
			}
		}
		return nil
	}
	// Forward (escape hatch): Client-level segment first, registration order.
	for i, h := range ch {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.safeCallResponseHook(ctx, h, req, resp, HookIDOnAfterResponse, i, "client"); err != nil {
			return err
		}
	}
	for j, h := range rh {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.safeCallResponseHook(ctx, h, req, resp, HookIDOnAfterResponse, len(ch)+j, "request"); err != nil {
			return err
		}
	}
	return nil
}

// dispatchAfterDecodeHooks runs the HK-011 OnAfterDecode chain after the
// HK-009 decoder finished (success: result non-nil, decodeErr nil; failure:
// result nil, decodeErr set) and before the response is returned to the
// caller (hook spec §5.1.2 step 14b). The caller MUST NOT invoke it when
// decoding was skipped (DecodeSkipped).
//
// HK-011 is an event-style void observation point (hook spec §4.1.1 HK-011,
// appendix B.16): it can neither short-circuit nor influence the final
// return value. A panic inside one hook is recovered, reported to HK-006 and
// the remaining HK-011 hooks still run — dispatch therefore returns nothing.
// Ordering matches HK-002: reverse by default, forward when
// SetReverseResponseHooks(false). No ctx check runs here: decoding is
// complete and the observation of it must not be dropped by a late
// cancellation.
func (c *Client) dispatchAfterDecodeHooks(ctx context.Context, req *Request, resp *Response, result any, decodeErr error) {
	ch := c.onAfterDecode
	rh := req.reqOnAfterDecode
	if len(ch) == 0 && len(rh) == 0 {
		return // zero-hook fast path
	}
	if c.reverseResponseHooks {
		// Reverse: Request-level back to front, then Client-level. Index
		// stays the logical global index (clientLen + requestIdx, T-60).
		for j := len(rh) - 1; j >= 0; j-- {
			c.safeCallAfterDecodeHook(ctx, rh[j], req, resp, result, decodeErr, HookIDOnAfterDecode, len(ch)+j, "request")
		}
		for i := len(ch) - 1; i >= 0; i-- {
			c.safeCallAfterDecodeHook(ctx, ch[i], req, resp, result, decodeErr, HookIDOnAfterDecode, i, "client")
		}
		return
	}
	// Forward (escape hatch): Client-level first, registration order.
	for i, h := range ch {
		c.safeCallAfterDecodeHook(ctx, h, req, resp, result, decodeErr, HookIDOnAfterDecode, i, "client")
	}
	for j, h := range rh {
		c.safeCallAfterDecodeHook(ctx, h, req, resp, result, decodeErr, HookIDOnAfterDecode, len(ch)+j, "request")
	}
}

// notifyError fires the HK-003 OnError chain exactly once per logical
// request when it finally fails (hook spec §4.1.1 HK-003). Order is
// registration-forward: Client-level segment, then Request-level. The hook
// is void and read-only — it MUST NOT influence the final error — so a panic
// inside one hook is recovered, reported to HK-006 and the remaining HK-003
// hooks still run (§4.3.3 "HK-003 panic → 继续后续 OnError"). No ctx check:
// cancellation is itself an HK-003 trigger condition, so the chain must run
// even with an already-canceled ctx. Preconditions (engine guarantees,
// §4.3.2): req and err are non-nil; resp may be nil. Cleanup (body drained
// and closed) happens in an outer frame BEFORE this call (§5.4.1, T-50).
func (c *Client) notifyError(ctx context.Context, req *Request, resp *Response, err error) {
	ch := c.onError
	// Segments keep the logical global Index convention (clientLen +
	// requestIdx, T-60) for the M3-05 observation lines.
	for i, h := range ch {
		c.safeCallErrorHook(ctx, h, req, resp, err, HookIDOnError, i, "client")
	}
	for j, h := range req.reqOnError {
		c.safeCallErrorHook(ctx, h, req, resp, err, HookIDOnError, len(ch)+j, "request")
	}
}

// notifyRetry fires the HK-005 OnRetry chain after a retry has been decided
// and the backoff wait has completed, before the next attempt re-enters
// HK-008/HK-001 (hook spec §4.1.1 HK-005, §5.1.2 step 13e). attempt is the
// number of completed attempts (1 before the first retry — the caller owns
// this semantics, T-10). Order is registration-forward: Client-level, then
// Request-level. Void event: a panic is recovered, reported to HK-006 and
// the remaining hooks still run; the retry loop is never interrupted. No ctx
// check here: the cancellation guard for HK-005 lives at the backoff wait
// (§4.1.1 HK-005 "ctx 取消", T-35) and at the top of the retry loop
// (§5.1.2 step 4), both owned by retry.go (M2-07).
func (c *Client) notifyRetry(ctx context.Context, req *Request, resp *Response, err error, attempt int) {
	ch := c.onRetry
	// Logical global Index convention (clientLen + requestIdx, T-60).
	for i, h := range ch {
		c.safeCallRetryHook(ctx, h, req, resp, err, attempt, HookIDOnRetry, i, "client")
	}
	for j, h := range req.reqOnRetry {
		c.safeCallRetryHook(ctx, h, req, resp, err, attempt, HookIDOnRetry, len(ch)+j, "request")
	}
}

// notifyPanic fires the HK-006 OnPanic chain after any Layer 1 hook or
// built-in middleware panic has been recovered (hook spec §4.1.1 HK-006,
// §5.1.2 PANIC PATH). recovered is the raw recover() value, never wrapped
// (T-12); req may be nil when the panic hit before the request was usable.
// Registration is Client-level only — no Request-level segment exists — so
// the recover chain is never polluted by the failing request's own hooks.
// Each hook runs behind a second-level guard: a panicking PanicHook is
// recovered again and swallowed; HK-006 is never re-triggered (no
// recursion, T-13). Void: HK-006 cannot influence the main flow; the panic
// conversion to *HookError (pipeline hooks) or the swallow (event hooks) is
// decided by the caller's safeCallXxx guard, not here.
func (c *Client) notifyPanic(ctx context.Context, req *Request, recovered any) {
	for i, h := range c.onPanic {
		c.safeCallPanicHook(ctx, h, req, recovered, i)
	}
}

// safeCallRequestHook invokes one HK-001 hook behind the engine recover
// guard (10-arch §4.4). A returned error is wrapped as
// *HookError{Panicked:false} so callers can locate the failing extension
// point with errors.As while errors.Is still reaches the original error
// through Unwrap (11-api §7.4 rule 2, T-04/T-33). A panic is recovered,
// reported once to HK-006 with the raw value, and converted into
// *HookError{Panicked:true} carrying Err = fmt.Errorf("panic: %v", r)
// (hook spec B.8, T-12). The fmt call and the HookError allocation sit on
// the cold branches only; the successful call path allocates nothing
// (open-coded defer, 12-perf §4.4).
func (c *Client) safeCallRequestHook(ctx context.Context, h RequestHook, req *Request, hookID string, index int, level string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			hookErr := &HookError{HookID: hookID, HookName: hookNameForID(hookID), Index: index, Level: level, Panicked: true, Err: fmt.Errorf("panic: %v", r)}
			c.notifyPanic(ctx, req, r)
			c.logHookPanic(hookErr, hookID, index, level)
			err = hookErr
		}
	}()
	start := c.hookTimerStart()
	callErr := h(ctx, req)
	c.observeHookDispatch(start, hookID, index, level)
	if callErr != nil {
		return &HookError{HookID: hookID, HookName: hookNameForID(hookID), Index: index, Level: level, Panicked: false, Err: callErr}
	}
	return nil
}

// safeCallRawRequestHook invokes one HK-010 hook behind the engine recover
// guard. Semantics mirror safeCallRequestHook (short-circuit wrap, panic →
// *HookError{Panicked:true} + HK-006); the hook itself receives only the
// native *http.Request, while req is kept for the HK-006 notification
// (hook spec §4.1.1 HK-010: the caller must discard the request after a
// panic — the *HookError return signals that duty).
func (c *Client) safeCallRawRequestHook(ctx context.Context, h RawRequestHook, httpReq *http.Request, req *Request, hookID string, index int, level string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			hookErr := &HookError{HookID: hookID, HookName: hookNameForID(hookID), Index: index, Level: level, Panicked: true, Err: fmt.Errorf("panic: %v", r)}
			c.notifyPanic(ctx, req, r)
			c.logHookPanic(hookErr, hookID, index, level)
			err = hookErr
		}
	}()
	start := c.hookTimerStart()
	callErr := h(ctx, httpReq)
	c.observeHookDispatch(start, hookID, index, level)
	if callErr != nil {
		return &HookError{HookID: hookID, HookName: hookNameForID(hookID), Index: index, Level: level, Panicked: false, Err: callErr}
	}
	return nil
}

// safeCallResponseHook invokes one HK-002 hook behind the engine recover
// guard. Semantics mirror safeCallRequestHook: returned error →
// *HookError{Panicked:false} short-circuit (T-05), panic →
// *HookError{Panicked:true} + one HK-006 notification (T-62). Resource
// cleanup is unaffected either way: the caller's cleanup defer sits in an
// outer frame (hook spec §5.4.1/§5.4.2, T-48/T-49).
func (c *Client) safeCallResponseHook(ctx context.Context, h ResponseHook, req *Request, resp *Response, hookID string, index int, level string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			hookErr := &HookError{HookID: hookID, HookName: hookNameForID(hookID), Index: index, Level: level, Panicked: true, Err: fmt.Errorf("panic: %v", r)}
			c.notifyPanic(ctx, req, r)
			c.logHookPanic(hookErr, hookID, index, level)
			err = hookErr
		}
	}()
	start := c.hookTimerStart()
	callErr := h(ctx, req, resp)
	c.observeHookDispatch(start, hookID, index, level)
	if callErr != nil {
		return &HookError{HookID: hookID, HookName: hookNameForID(hookID), Index: index, Level: level, Panicked: false, Err: callErr}
	}
	return nil
}

// safeCallAfterDecodeHook invokes one HK-011 hook behind a recover guard.
// HK-011 is void and cannot short-circuit: a panic is recovered, reported to
// HK-006, logged at Error (13-obs §2.2 "Hook panic") and swallowed — the
// decoded result and the final return value stay untouched and the caller
// continues with the remaining hooks (hook spec §4.1.1 HK-011 "recover →
// 继续执行后续 HK-011 Hook + 触发 HK-006"). No *HookError is constructed on
// this path because nothing is propagated. hookID/index/level feed the M3-05
// observation (slow-hook warning + V(2) trace) and the panic log line.
func (c *Client) safeCallAfterDecodeHook(ctx context.Context, h AfterDecodeHook, req *Request, resp *Response, result any, decodeErr error, hookID string, index int, level string) {
	defer func() {
		if r := recover(); r != nil {
			c.notifyPanic(ctx, req, r)
			c.logHookPanic(fmt.Errorf("panic: %v", r), hookID, index, level)
		}
	}()
	start := c.hookTimerStart()
	h(ctx, req, resp, result, decodeErr)
	c.observeHookDispatch(start, hookID, index, level)
}

// safeCallErrorHook invokes one HK-003 hook behind a recover guard. Void
// event: a panic is recovered, reported to HK-006, logged at Error and
// swallowed; the final error of the request is never modified and the caller
// continues with the remaining OnError hooks (hook spec §4.1.1 HK-003
// "recover → 继续执行后续 OnError Hook + 触发 HK-006", §4.3.3).
// hookID/index/level feed the M3-05 observation and the panic log line.
func (c *Client) safeCallErrorHook(ctx context.Context, h ErrorHook, req *Request, resp *Response, err error, hookID string, index int, level string) {
	defer func() {
		if r := recover(); r != nil {
			c.notifyPanic(ctx, req, r)
			c.logHookPanic(fmt.Errorf("panic: %v", r), hookID, index, level)
		}
	}()
	start := c.hookTimerStart()
	h(ctx, req, resp, err)
	c.observeHookDispatch(start, hookID, index, level)
}

// safeCallRetryHook invokes one HK-005 hook behind a recover guard. Void
// event: a panic is recovered, reported to HK-006, logged at Error and
// swallowed; the retry loop is never interrupted and the caller continues
// with the remaining OnRetry hooks (hook spec §4.1.1 HK-005 "recover →
// 继续后续 Hook + 触发 HK-006；MUST NOT 中断重试循环"). hookID/index/level
// feed the M3-05 observation and the panic log line.
func (c *Client) safeCallRetryHook(ctx context.Context, h RetryHook, req *Request, resp *Response, err error, attempt int, hookID string, index int, level string) {
	defer func() {
		if r := recover(); r != nil {
			c.notifyPanic(ctx, req, r)
			c.logHookPanic(fmt.Errorf("panic: %v", r), hookID, index, level)
		}
	}()
	start := c.hookTimerStart()
	h(ctx, req, resp, err, attempt)
	c.observeHookDispatch(start, hookID, index, level)
}

// safeCallPanicHook invokes one HK-006 hook behind the second-level recover
// guard. A PanicHook that panics itself is recovered again and the panic is
// swallowed — HK-006 is NOT triggered a second time (anti-recursion, hook
// spec §4.1.1 HK-006 "防递归", T-13) — and the caller continues with the
// remaining PanicHooks. The recovered value never escapes this frame, but
// the swallow MUST still leave a diagnostic trace: the second-level guard
// logs the panic at Error (hook spec §4.1.1 HK-006 "吞掉并记日志" — the log
// item deferred by M2-03, since landed). index feeds the log line and the
// dispatch observation (observeHookDispatch); HK-006 is client-level only,
// so level is the constant "client".
func (c *Client) safeCallPanicHook(ctx context.Context, h PanicHook, req *Request, recovered any, index int) {
	defer func() {
		if r := recover(); r != nil {
			// Second-level guard: swallow, never re-notify HK-006.
			c.logHookPanic(fmt.Errorf("panic: %v", r), HookIDOnPanic, index, "client")
		}
	}()
	start := c.hookTimerStart()
	h(ctx, req, recovered)
	c.observeHookDispatch(start, HookIDOnPanic, index, "client")
}
