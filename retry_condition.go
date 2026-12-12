package resty

import (
	"context"
	"math"
	"net/http"
	"strconv"
	"time"
)

// evaluateRetryConditions runs the HK-004 RetryCondition predicates and
// OR-reduces their results into the retry decision (hook spec §4.1.1 HK-004,
// 11-api §5, contract C-05). It is called by the retry loop (retry.go, M2-07)
// after HK-002 and before the backoff computation.
//
// Semantics:
//
//   - Segmented iteration: the Client-level conditions run first, then the
//     Request-level conditions (D-24: request-level HK-004 is effective).
//     Both slices are iterated in place and never copied (hot-path rule
//     shared with the hook engine, 12-perf §4).
//   - Default (retryConditionExhaustive == false): OR with early-exit — the
//     first true result returns immediately and skips the remaining
//     conditions (hook spec §6.4.2a: the engine MAY early-exit).
//   - Exhaustive (retryConditionExhaustive == true): every condition is
//     evaluated and the results are OR-aggregated afterwards; early-exit is
//     disabled.
//   - A panicking condition counts as false — a broken predicate MUST NOT
//     cause endless retries (roadmap §9.12) — and the raw recovered value is
//     reported through notifyPanic so the engine can trigger HK-006, as the
//     HK-004 contract requires (hook spec §4.1.1: "recover → false + HK-006").
//
// Preconditions (engine guarantees, hook spec §4.1.1 HK-004): req is non-nil
// and at least one of resp and err is non-nil; resp is nil on network errors
// and err is nil for status-based decisions. The RetryCount and ctx deadline
// caps are enforced by the caller (retry.go), not here.
//
// notifyPanic MUST be the engine's panic-safe HK-006 dispatcher; it receives
// the raw recover() value unwrapped, once per panicking condition, on the
// same goroutine. A nil notifyPanic skips the notification (defensive: the
// decision semantics are unaffected). This file deliberately references no
// symbol from hook_engine.go (M2-03, written in parallel); the recover guard
// is self-contained in callRetryConditionGuarded.
//
// Hot path: with no conditions registered (both segments empty) the function
// returns false immediately. Evaluation performs no fmt, no reflection and
// no map lookup; the only allocation risk is the caller's notifyPanic value
// itself.
func evaluateRetryConditions(ctx context.Context, req *Request, resp *Response, err error, notifyPanic func(recovered any)) bool {
	clientConds := req.client.retryConditions
	reqConds := req.reqRetryConditions
	if len(clientConds) == 0 && len(reqConds) == 0 {
		return false // zero-condition fast path: no user predicate can ask for a retry
	}

	exhaustive := req.client.retryConditionExhaustive
	shouldRetry := false

	// Segment 1: Client-level conditions, registration order (hook spec
	// §6.3.2: HK-004 is a forward-ordered strategy hook).
	for _, cond := range clientConds {
		if callRetryConditionGuarded(cond, ctx, req, resp, err, notifyPanic) {
			if !exhaustive {
				return true // OR early-exit after the first true
			}
			shouldRetry = true
		}
	}
	// Segment 2: Request-level conditions, registration order (D-24).
	for _, cond := range reqConds {
		if callRetryConditionGuarded(cond, ctx, req, resp, err, notifyPanic) {
			if !exhaustive {
				return true
			}
			shouldRetry = true
		}
	}
	return shouldRetry
}

// callRetryConditionGuarded invokes a single HK-004 predicate behind a
// recover guard. A panic is converted into a false result (conservative:
// a decision-hook failure must never trigger endless retries, roadmap §9.12)
// and the raw recovered value is handed to notifyPanic for HK-006 dispatch
// (hook spec §4.1.1 HK-004: "recover → 该条件视为 false + 触发 HK-006").
//
// The guard is self-contained in this file by orchestrator ruling: it
// deliberately does not reuse the hook engine's safeCallXxx helpers
// (hook_engine.go is written in parallel by M2-03).
//
// notifyPanic itself is expected to be panic-safe — hook spec §4.1.1 HK-006
// requires the engine to recover a panicking PanicHook a second time and
// swallow it — so a panic escaping notifyPanic propagates to the caller and
// is not caught here (no duplicated recursion guard).
func callRetryConditionGuarded(cond RetryConditionFunc, ctx context.Context, req *Request, resp *Response, err error, notifyPanic func(recovered any)) (result bool) {
	defer func() {
		if recovered := recover(); recovered != nil {
			result = false
			if notifyPanic != nil {
				notifyPanic(recovered)
			}
		}
	}()
	return cond(ctx, req, resp, err)
}

// parseRetryAfter extracts the server's backoff hint from the Retry-After
// response header (F12, 15-eco §2.3). It understands exactly the two formats
// defined by RFC 9110 §10.2.3:
//
//   - delay-seconds: a non-negative integer, e.g. "120" → 120s. Parsed
//     values that would overflow time.Duration saturate to its maximum
//     instead of wrapping negative; an input beyond the int64 range fails
//     strconv parsing and falls back to the configured backoff like any
//     other unparsable text.
//   - HTTP-date: e.g. "Wed, 21 Oct 2026 07:28:00 GMT", parsed with
//     http.ParseTime (covers IMF-fixdate, RFC 850 and ANSI C asctime,
//     RFC 9110 §5.6.7) → the duration until that instant; a date in the
//     past clamps to 0 ("retry now").
//
// The second return value reports whether a usable hint was parsed. Every
// other input — missing header, empty value, negative or unparsable text —
// fails silently (0, false) so the caller falls back to the configured
// BackoffFunc (F12: parse failure silently falls back to the built-in
// backoff).
//
// Composition is NOT done here: retry.go (M2-07) applies
// max(Retry-After, backoff) capped by retryTimeout (15-eco §2.3, T-159).
//
// parseRetryAfter is nil-safe: a nil *Response, or a Response without an
// underlying *http.Response (engine-level failure), returns (0, false).
// The returned duration is never negative.
func parseRetryAfter(resp *Response) (time.Duration, bool) {
	if resp == nil || resp.rawResponse == nil {
		return 0, false
	}
	value := resp.rawResponse.Header.Get("Retry-After")
	if value == "" {
		return 0, false
	}

	// Format 1: delay-seconds. The RFC grammar is 1*DIGIT, so a successfully
	// parsed negative value is treated as a parse failure and falls through
	// to the HTTP-date attempt below.
	if secs, perr := strconv.ParseInt(value, 10, 64); perr == nil && secs >= 0 {
		const maxSecs = int64(math.MaxInt64 / int64(time.Second))
		if secs > maxSecs {
			return time.Duration(math.MaxInt64), true // saturate: never wrap negative
		}
		return time.Duration(secs) * time.Second, true
	}

	// Format 2: HTTP-date.
	if when, perr := http.ParseTime(value); perr == nil {
		d := time.Until(when)
		if d < 0 {
			d = 0 // date already passed: server says retry immediately
		}
		return d, true
	}

	return 0, false // silent fallback: the caller uses the configured backoff
}
