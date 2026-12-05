package resty

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// This file implements the retry main loop (15-eco §2.4, 10-arch §4.8, hook
// spec §5.1.2 steps 12–13, roadmap §9.8). Division of labor with the request
// pipeline (middleware.go, wired in M2-08):
//
//   - The loop (this file) owns: retry-count resolution, the per-attempt
//     context construction (attempt value + requestTimeout layer, 11-api
//     §8.3), HK-004 evaluation (via evaluateRetryConditions), the pre-retry
//     drain (drainAndClose, ≤256 KiB), the backoff computation with the
//     Retry-After preference and the retryTimeout wait cap, the cancellation
//     guards (T-68/T-35), the HK-005 notification (notifyRetry), the
//     GetBody-broken retry disable (hook spec §5.4.4) and the
//     ErrRetryExhausted / ErrBodyStreamNoRetry sentinel semantics. HK-004 is
//     evaluated on the UNDECODED attempt response — the decode stage now runs
//     once, after this loop returns, in execute's tail (hook spec §5.1.2 step
//     12 precedes step 14b; P1-2) — so retry conditions observe nil
//     Result()/Error() (§4.2.3 HK-004 row).
//   - The attempt pipeline (runAttempt, provided by the caller) owns: the
//     per-attempt chain encode(HK-008) → HK-001 → build → HK-010 → RoundTrip
//     → body buffering → HK-002 — every attempt re-runs it completely (15-eco
//     §2.4 invariant 1: auth refresh / signature recompute rely on this). It
//     does NOT decode, fire HK-011 or apply errorOnNon2xx: those run once in
//     execute's tail after this loop exits (§5.1.2 step 14a/14b; P1-2).
//   - HK-003 (notifyError) is fired by the caller on the final failure
//     return value (hook spec §5.4.1: cleanup precedes notification); the
//     error this loop returns is already final and wrapped (§7.4 rule 4).

// executeWithRetry runs the retry main loop around the single-attempt
// pipeline runAttempt (internal contract of M2-07; middleware.go calls it
// at the "=== Retry loop" step of the attempt pipeline, M2-08).
//
// ctx is the total context: the caller has already applied withTotalTimeout
// (11-api §8.4 — the outermost layer), and the loop holds it for the whole
// logical request so totalTimeout expiry cascades to every derived
// per-attempt context and aborts every backoff wait (T-158).
//
// runAttempt is invoked exactly once per attempt with a fresh child context
// built by the loop (attempt value + withAttemptTimeout; a canceled context
// is never reused, 11-api §8.3, 12-perf §3.3). It must run the per-attempt
// pipeline (encode → HK-001 → build → HK-010 → RoundTrip → buffer → HK-002)
// and follow the execute return contract C-01: a non-nil *Response always, a
// non-nil error only for engine-level failures. A non-2xx status is NOT an
// engine error here — it surfaces via resp.IsError, and the errorOnNon2xx
// status error is constructed post-loop in execute's tail (§5.1.2 step 14a),
// never inside runAttempt. It must NOT apply the timeout layers itself, NOT
// evaluate HK-004, NOT fire HK-005, and NOT decode / fire HK-011 — those
// belong to this loop and to execute's post-loop tail (P1-2). The loop
// maintains r.attempt (1-based) before each call.
//
// Per-attempt sequence (hook spec §5.1.2 steps 12–13, 15-eco §2.4):
//
//  1. runAttempt → (resp, err); HK-004 is evaluated afterwards under the
//     still-live attempt context (evaluateRetryConditions with the
//     notifyPanic closure bridging c.notifyPanic for HK-006).
//  2. No retry decision → return (resp, err) unchanged. On EVERY final
//     return the attempt cancel is settled via releaseAttemptCancel: a
//     streaming final response carries it to the user (heldCancel, fired by
//     the wrapped RawBody's Close — P0 streaming-timeout fix), everything
//     else cancels immediately.
//  3. Retry budget exhausted (attempt > maxRetries) → the final error (when
//     non-nil) is wrapped as "%w: %w" with ErrRetryExhausted so errors.Is
//     reaches both the sentinel and the root cause (T-156, 11-api §7.4
//     rule 1); a nil error returns as-is (contract C-01: non-2xx without
//     errorOnNon2xx is not an error).
//  4. Total context expired → stop retrying and return the attempt result
//     (the cancellation error is already carried by err; the loop never
//     invents one over a successful response).
//  5. GetBody broken by HK-010 (Body != nil && GetBody == nil) → log
//     logr.Error and disable retries for this request (RetryCount treated
//     as 0, hook spec §5.4.4, 12-perf §7.2, T-70/T-146).
//  6. Drain and close the previous response body (drainAndClose, ≤256 KiB —
//     connection reuse, T-141/T-142; idempotent when the attempt pipeline
//     already closed it; in streaming mode this is the only closer since
//     the response is discarded instead of handed to the user). The drain
//     runs under the STILL-LIVE attempt context and only afterwards is the
//     cancel invoked (I6): draining a canceled connection cannot consume
//     the body and destroys the reuse of every streamed retry round (hook
//     spec §5.4.6).
//  7. Backoff: d = backoffFunc(attempt, resp, err) (nil → DefaultBackoff);
//     a parsable Retry-After wins with max(retryAfter, d) (15-eco §2.3).
//  8. Wait under withRetryTimeout: select on the timer vs the capped wait
//     context; retryTimeout expiry caps the wait at the budget and the
//     retry proceeds (T-159), while total-context cancellation aborts
//     immediately, skips HK-005 and returns ctx.Err() (T-68/T-35).
//  9. HK-005: notifyRetry(ctx, r, resp, err, attempt) fires after the wait
//     completed and before the next attempt (hook spec §4.1.1 HK-005;
//     attempt is 1-based — 1 before the first retry, T-10/T-22).
//
// Zero-retry fast path (12-perf §7): a resolved retry count <= 0 with no
// HK-004 conditions registered anywhere executes exactly one attempt with
// no loop machinery — no closures, no timers, no drain, no notifications —
// keeping the zero-configuration hot path allocation-free (identical ctx
// layering to the pre-retry baseline).
//
// A non-replayable request body short-circuits before any attempt when
// retries are enabled: isBodyStream (SetBodyStream contract) OR multipart
// parts (isMultipart — the representation wins over every other body,
// request.go body contract, even when a later non-stream body setter
// cleared the flag) with maxRetries > 0 returns
// ErrBodyStreamNoRetry alongside an empty Response (T-106/T-143, 12-perf
// §7.1 escape hatch). Body replay across attempts relies on the pipeline's
// one-time encoded r.bodyBytes plus the *bytes.Reader GetBody snapshot: the
// loop never copies or re-encodes the body, so every attempt sends
// byte-identical bytes (T-139/T-140/T-145).
func (c *Client) executeWithRetry(ctx context.Context, r *Request, runAttempt func(ctx context.Context) (*Response, error)) (*Response, error) {
	// Resolve the effective retry budget: the Request-level override wins
	// when set; a negative count normalizes to 0 (T-72: never loop forever).
	maxRetries := c.retryCount
	if r.retryCount != nil {
		maxRetries = *r.retryCount
	}
	if maxRetries < 0 {
		maxRetries = 0
	}

	// Streaming bodies are non-replayable: with retries enabled the request
	// short-circuits before anything is sent (T-106/T-143). Multipart parts
	// carry the same fact even when a later non-stream body setter cleared
	// the isBodyStream flag (F-2): the multipart representation still wins
	// at build time (request.go body contract), so the request remains a
	// non-replayable upload.
	if (r.isBodyStream || r.isMultipart()) && maxRetries > 0 {
		return newResponse(r, nil, nil, time.Time{}, ErrBodyStreamNoRetry), ErrBodyStreamNoRetry
	}

	hasConds := len(c.retryConditions) > 0 || len(r.reqRetryConditions) > 0

	// Zero-retry fast path: one attempt, no machinery (12-perf §7).
	if maxRetries <= 0 && !hasConds {
		r.attempt = 1
		attemptCtx, cancelAttempt := c.newAttemptContext(ctx, r)
		resp, err := runAttempt(attemptCtx)
		releaseAttemptCancel(r, resp, cancelAttempt)
		return resp, err
	}

	// P2-10: the host label of the retry-path recording points (the Info
	// retry line and RecordRetry) is resolved AT MOST ONCE per logical
	// request and then reused, mirroring the execute entry's "compute the
	// labels once, share them between both calls" pattern (middleware.go).
	// metricsHostFor re-resolves and re-parses the URL, so the former
	// per-retry recomputation paid that cost on every scheduled retry and
	// could drift from the entry label when a hook rewrote path/query
	// parameters mid-flight. Lazily resolved inside the observer gate below,
	// so the observer-free path — and the zero-retry fast path above — pay
	// nothing (G-08).
	var retryHost string
	retryHostResolved := false

	// General retry loop. attempt is 1-based throughout (T-22/T-162): it
	// counts completed attempts and equals the number of the retry about to
	// be scheduled while inside the retry branch.
	for attempt := 1; ; attempt++ {
		r.attempt = attempt
		attemptCtx, cancelAttempt := c.newAttemptContext(ctx, r)
		resp, err := runAttempt(attemptCtx)

		// HK-004 (step 12), evaluated under the still-live attempt context
		// so the conditions observe the same ctx as the pipeline hooks. The
		// notifyPanic closure bridges the recover guard to HK-006; it is the
		// documented single allocation risk of the evaluation and is only
		// created when conditions exist to panic.
		var notifyPanic func(recovered any)
		if hasConds {
			notifyPanic = func(recovered any) { c.notifyPanic(attemptCtx, r, recovered) }
		}
		shouldRetry := evaluateRetryConditions(attemptCtx, r, resp, err, notifyPanic)

		if !shouldRetry {
			releaseAttemptCancel(r, resp, cancelAttempt)
			return resp, err
		}
		// Step 12 caps, left to right: budget, then total context.
		if attempt > maxRetries {
			// Retries exhausted while the conditions still ask for one:
			// mark the final error (T-156). A nil error stays nil — a
			// non-2xx response is not an engine failure (contract C-01).
			releaseAttemptCancel(r, resp, cancelAttempt)
			if err != nil {
				return resp, fmt.Errorf("%w: %w", ErrRetryExhausted, err)
			}
			return resp, err
		}
		if ctx.Err() != nil {
			// Total context expired/canceled: stop retrying and return the
			// attempt result as-is (step 14); a canceled attempt already
			// carries context.Canceled/DeadlineExceeded in err (T-68).
			releaseAttemptCancel(r, resp, cancelAttempt)
			return resp, err
		}
		// HK-010 replaced the request Body without installing GetBody: the
		// next attempt would send an empty/misaligned body, so retries are
		// disabled for this request (hook spec §5.4.4, T-70/T-146). The
		// check is loop-owned; the pipeline MUST NOT duplicate it. The Error
		// level is what §5.4.4 detection rule (a) requires, and logr's Error
		// contract carries a non-nil error value (P2-8: funcr renders a nil
		// err as "<nil>" and bridged sinks may reject it), so the literal
		// description travels in the constructed error while the message
		// stays a literal constant (13-obs §2.4). Cold path: retry-branch
		// misuse only.
		if httpReq := r.rawRequest; httpReq != nil && httpReq.Body != nil && httpReq.GetBody == nil {
			c.logger.Error(
				errors.New("resty: retries disabled: request Body replaced without GetBody (HK-010)"),
				"resty: retries disabled: request Body replaced without GetBody")
			releaseAttemptCancel(r, resp, cancelAttempt)
			return resp, err
		}

		// Step 13a: drain and close the previous response body before the
		// next attempt (≤256 KiB, connection reuse; idempotent when the
		// attempt cleanup already closed it). The drain MUST run while the
		// attempt context is still LIVE (I6): net/http returns a connection
		// to the pool only when its body was consumed under the request's
		// context — draining after cancelAttempt fails on the canceled
		// connection and destroys the reuse of every streamed retry round
		// (hook spec §5.4.6 "排水与复用").
		if resp != nil && resp.rawResponse != nil {
			drainAndClose(resp.rawResponse.Body)
		}
		// The attempt is now fully settled (HK-004 evaluated, the discarded
		// body drained): release its context. A discarded response never
		// travels to the user, so only the final-return paths above can
		// transfer the cancel (releaseAttemptCancel).
		cancelAttempt()

		// Step 13b: backoff, with the server's Retry-After hint winning as
		// max(retryAfter, backoff) when parsable (15-eco §2.3, T-159).
		backoff := c.backoffFunc
		if backoff == nil {
			backoff = DefaultBackoff()
		}
		d := backoff(attempt, resp, err)
		if retryAfter, ok := parseRetryAfter(resp); ok && retryAfter > d {
			d = retryAfter
		}

		// M3-05: the Info-level retry-decision line (13-obs §2.2: Info is the
		// production-visible level and "retrying request" is its canonical
		// example; §5.3 debug table confirms Info for 重试决策). Fires once
		// per scheduled retry, before the backoff wait — so the timestamp
		// reflects the decision, not the completed wait. Sink-gated (§2.1) so
		// the discard logger never pays the kv/host/reason construction;
		// field names per the §2.3 whitelist. max_attempts is the total
		// attempt budget (retries + the first attempt), matching the 1-based
		// attempt counter. The host label is the once-resolved retryHost
		// (P2-10), shared with RecordRetry below.
		if !retryHostResolved && (c.logger.GetSink() != nil || c.metricsRecorder != nil) {
			retryHost = metricsHostFor(r)
			retryHostResolved = true
		}
		if c.logger.GetSink() != nil {
			c.logger.Info("retrying request",
				"method", r.method,
				"host", retryHost,
				"attempt", attempt,
				"max_attempts", maxRetries+1,
				"backoff_ms", float64(d.Microseconds())/1000.0,
				"reason", retryReason(resp, err))
		}

		// Step 13c: the wait is bounded by retryTimeout (withRetryTimeout,
		// contract C-03) and aborts on total-context cancellation. The
		// explicit timer is stopped on every exit so an aborted long
		// backoff leaves nothing behind (goleak-clean, T-92).
		waitCtx, waitCancel := withRetryTimeout(ctx, c)
		timer := time.NewTimer(d)
		select {
		case <-timer.C:
		case <-waitCtx.Done():
		}
		timer.Stop()
		waitCancel()
		if ctxErr := ctx.Err(); ctxErr != nil {
			// Canceled during the wait: HK-005 MUST NOT fire; the previous
			// body is already drained (step 13a) and the raw ctx error is
			// returned for HK-003 (T-35/T-68, hook spec §5.1.2 step 13c).
			return resp, ctxErr
		}

		// Steps 13d/13e: the attempt counter advances with the loop; HK-005
		// fires after the completed wait and before the next attempt with
		// the 1-based number of completed attempts (T-10: sequence 1,2,…).
		// M3-05: retries_total feeds at the same anchor point — one
		// RecordRetry per scheduled retry (T-174: 2 retries → 2 calls); the
		// exhausted/canceled exits above never reach it. nil recorder: one
		// check, no call (T-171). The host label is the once-resolved
		// retryHost (P2-10 — the former per-retry metricsHostFor
		// recomputation is gone), resolved above under the combined observer
		// gate which covers the recorder. P2-2: the call runs behind the
		// engine recover guard (safeRecordRetry, metrics.go) — a panicking
		// third-party recorder must not pierce the retry loop into the
		// caller's goroutine.
		if c.metricsRecorder != nil {
			safeRecordRetry(c.metricsRecorder, c.logger, r.method, retryHost, attempt)
		}
		c.notifyRetry(ctx, r, resp, err, attempt)
	}
}

// releaseAttemptCancel settles the per-attempt context on a FINAL return of
// the retry loop (the response travels back through execute to the user). A
// streaming-mode final response that reached the wire (SetDoNotParseResponse
// with a live rawResponse) TRANSFERS the CancelFunc onto resp.heldCancel
// instead of firing it: net/http binds resp.Body readability to the wire
// request's context, so canceling here would silently truncate the RawBody
// the user is about to read (12-perf §3.1 streaming row: the engine MUST NOT
// close; 04-conv F08: ownership transfer). The held cancel — joined by the
// total-timeout cancel at execute's tail — is fired by the wrapped RawBody's
// Close (heldCancelBody, response_body.go; wiring: middleware.go execute
// tail); the WithTimeout deadline itself is
// preserved and keeps bounding the read window (11-api §8.4). Every other
// final response (buffered mode, engine failures that never reached the
// wire) cancels immediately, as before the transfer existed.
func releaseAttemptCancel(r *Request, resp *Response, cancelAttempt context.CancelFunc) {
	if r.doNotParseResponse && resp != nil && resp.rawResponse != nil {
		// C1 (ERC3 perf report §5): the held-cancel slice's structural
		// maximum is two entries — the attempt cancel appended here and the
		// total cancel execute's tail appends right after — so the first
		// append pre-sizes cap 2 and the tail append reslices in place
		// instead of growing (the former cap 0→1→2 growth cost one extra
		// allocation per streaming request). Every retry exit calls this
		// helper at most once per logical request, always on a final
		// return, so a non-nil slice here keeps plain append semantics.
		if resp.heldCancel == nil {
			resp.heldCancel = make([]context.CancelFunc, 0, 2)
		}
		resp.heldCancel = append(resp.heldCancel, cancelAttempt)
		return
	}
	cancelAttempt()
}

// retryReason renders the reason field of the Info retry line (13-obs §2.2/
// §2.3): the error that drove the HK-004 decision when the attempt failed,
// otherwise the response status line — condition-driven retries on
// error-free responses (5xx/429 policies) report what the server sent. Both
// are plain string reads, constructed only behind the logger sink gate
// (13-obs §2.4). Empty when neither source exists (canceled-before-any-
// response degenerate paths).
func retryReason(resp *Response, err error) string {
	if err != nil {
		return err.Error()
	}
	if resp != nil && resp.rawResponse != nil {
		return resp.Status()
	}
	return ""
}

// newAttemptContext builds the fresh per-attempt child context (11-api
// §8.3: every attempt derives from the value-injected total context; a
// canceled context is never reused). It layers, in order: the attempt
// context value (1-based r.attempt, gated by the D-21 injection switch and
// read back via AttemptFromContext, T-162) and the requestTimeout layer
// (withAttemptTimeout, contract C-03). The caller MUST invoke the returned
// CancelFunc once the attempt (and its HK-004 evaluation) is done — or, on a
// streaming final return, transfer it to the response
// (releaseAttemptCancel); it is never nil.
func (c *Client) newAttemptContext(ctx context.Context, r *Request) (context.Context, context.CancelFunc) {
	if contextValuesEnabled(c) || hasAnyHook(c, r) {
		// D-21: the attempt value shares the injection gate with
		// injectRequestValues. contextValuesEnabled only covers client-level
		// hooks; the hasAnyHook(c, r) arm extends the gate with the
		// request-level registries so a request carrying exclusively
		// request-level hooks still reads the correct AttemptFromContext
		// value (M2-08 KF-3, T-162 prerequisite). r.attempt (set by the
		// loop) is authoritative.
		ctx = context.WithValue(ctx, ctxKeyAttempt, r.attempt)
	}
	return withAttemptTimeout(ctx, c, r)
}
