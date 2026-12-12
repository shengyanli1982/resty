package resty

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
)

// This file is the request orchestration engine (10-arch §7 data flow). The
// per-attempt pipeline (runAttempt, inside the retry loop) is:
// encode → HK-001 → build *http.Request (header merge) → HK-010 → host
// re-check → RoundTrip → buffer body with a single deferred close → HK-002.
// The retry loop (retry.go executeWithRetry) owns the attempt counter, the
// per-attempt contexts, the HK-004 decision (step 12) and the HK-005
// notification, on top of the frozen transport decoration chain
// (client_transport.go Build). AFTER the loop exits, execute's tail runs the
// final-response steps once: the SetErrorOnNon2xx status decision (step 14a),
// then decode (HK-009) → HK-011 (step 14b), then HK-003 on any final error.
//
// The step order is a design invariant and MUST NOT be rearranged. The SSOT is
// hook spec §5.1.2 (steps 6–14): HK-001 operates on the resty *Request BEFORE
// the wire request is built, so its mutations (SetHeader, SetBody, cookies,
// ...) are reflected in the build product (§3.2.1); and HK-004 (step 12) is
// evaluated on the UNDECODED response BEFORE decode (step 14b), so decode and
// HK-011 run exactly once per logical request, after the loop, never per
// attempt (§4.1.1 HK-011 idempotency; P1-2). NOTE: roadmap §9.13 lists an
// older "decode → HK-011 → HK-004" order that conflicts with the hook spec;
// per the P1-2 ruling the hook spec (Hook-contract authority) prevails, so
// HK-004 precedes the post-loop decode here.
//
// Observability (M3-05, 13-obs) is wired into this flow: the metrics gauge
// pair and the start clock at the execute entry, TraceInfo injection before
// the build and its snapshot after buffering, the debug request/curl and
// response dumps around RoundTrip, and RecordRequest plus the final Error/V(1)
// log lines at the execute exit — every site gated by a nil/bool/Enabled check
// so the default path stays at the B1 budget.

const (
	// defaultBodyContentType routes a pending body whose request declares no
	// Content-Type (14-testing T-103: struct/map bodies default to JSON).
	defaultBodyContentType = "application/json"

	// encodeBufferInitialSize is the default preallocation of the request
	// body encoding buffer (12-perf §2.1: 512B when the size is unknown;
	// bytes.Buffer grows amortized for larger payloads).
	encodeBufferInitialSize = 512

	// maxResponseBodyPrealloc bounds the Content-Length based preallocation
	// of the response buffer (12-perf §6.2 rule 9). A declared length beyond
	// the cap is not trusted upfront: the buffer starts at the cap and grows
	// amortized while the body actually arrives, so a hostile Content-Length
	// cannot force an unbounded single allocation.
	maxResponseBodyPrealloc = 1 << 20 // 1 MiB
)

// requestIDCounter assigns process-wide unique logical request IDs, shared
// by all retry attempts of one logical request (11-api §8.2).
var requestIDCounter atomic.Uint64

// nextRequestID returns the next logical request ID (non-empty, T-161). The
// base-36 rendering keeps log/metric correlation values compact; the hot
// path stays fmt-free (12-perf §2.4).
func nextRequestID() string {
	return strconv.FormatUint(requestIDCounter.Add(1), 36)
}

// execute runs the request pipeline (internal contract C-01): every exported
// execution method ((*Request).Execute/Send and the per-method shorthands on
// both *Request and *Client) funnels into it. method and url are recorded on
// the Request, and url is resolved against the client configuration (path
// params → base URL → query, see resolveURL).
//
// Entry chain: a closed client fails fast with ErrClientClosed (11-api
// §2.5); Build then freezes the transport decoration chain on the client's
// first request (implicit build, 11-api §2.1, T-85 — sync.Once keeps the
// freeze single even when concurrent first requests race) and surfaces the
// deferred configuration error channel: a registration rejected after the
// freeze (hook spec §6.1.3, T-17) is recorded on the client and returned by
// every execution until a new Client is built (§6.4.4).
//
// The per-attempt pipeline (the runAttempt closure below) is handed to the
// retry loop (retry.go executeWithRetry): the loop owns the attempt counter,
// the per-attempt context layers, the HK-004 evaluation, the HK-005
// notification and the pre-retry drain. HK-003 (notifyError) is dispatched
// exactly once here, on the final failure return value — the hooks receive
// the already-wrapped final error (11-api §7.4 rule 4) after every
// per-attempt cleanup defer has run (12-perf §3.1: cleanup precedes
// notification).
//
// Return contract:
//   - Engine-level failures (closed client, deferred configuration error,
//     URL/build errors, body limit, codec failures, hook short-circuits,
//     transport errors) return a non-nil error alongside a *Response built
//     via newResponse; before a response is received the raw response and
//     body are nil, and all Response getters safely report zero values (A2).
//   - Non-2xx responses return err == nil unless SetErrorOnNon2xx is enabled
//     (T-98/T-99); HTTP status errors are never stored in Response.err —
//     they surface via IsError/StatusCode (response.go contract).
func (r *Request) execute(method, url string) (*Response, error) {
	c := r.client

	// Requests issued after Close fail fast (11-api §2.5). The Close method
	// itself arrives in M3-04; the flag is authoritative from now on.
	if c.closed.Load() {
		return newResponse(r, nil, nil, time.Time{}, ErrClientClosed), ErrClientClosed
	}

	// Implicit Build (11-api §2.1): freeze the HK-007 decoration chain
	// before the first dispatch. Build also returns the deferred
	// configuration error (hook spec §6.1.3/§6.5.5, T-17) recorded by a
	// post-freeze registration such as WrapTransport; the error is sticky —
	// the frozen chain cannot be repaired, so a misconfigured client keeps
	// failing until it is replaced via Clone (§6.4.4).
	if err := c.Build(); err != nil {
		return newResponse(r, nil, nil, time.Time{}, err), err
	}

	r.method = method
	r.url = url

	// === M3-05 observability start (13-obs §2.2/§3, 15-eco §3.1) ===
	// The clock is read once per logical request, and only while an
	// observer exists: a metrics recorder needs the total duration
	// (RecordRequest spans every retry) and any injected logger needs
	// duration_ms on the final-failure and V(1) lines. The default client
	// (nil recorder, discard logger) pays two scalar checks and no
	// time.Now — nil-check skip per 12-perf §1.2 (T-171, G-08).
	var startedAt time.Time
	if c.metricsRecorder != nil || !c.logger.IsZero() {
		startedAt = time.Now()
	}
	// Active-request gauge: +1 at the entry, -1 on EVERY exit of execute —
	// error returns and panic unwinding included — via defer, so the pair
	// can never diverge and the gauge returns to zero (T-173). The labels
	// are computed once and shared by both calls. Deliberately NOT attached
	// to the per-attempt cleanup defer: retries would decrement per attempt
	// and the streaming mode registers no defer at all. nil recorder: the
	// whole block is skipped by the single check above (T-171).
	//
	// P2-2: both gauge legs run through the recover guard
	// (safeRecordActiveDelta, metrics.go) — a third-party recorder is user
	// code and the library-wide panic-convergence contract must hold here
	// as well. Ordering argument (metrics.go GoDoc has the full form): the
	// +1 call precedes the -1 defer's registration, so a +1 panic leaves
	// no dangling decrement; once the -1 defer IS registered, any later
	// RecordRequest panic unwinds through it, which is exactly why the
	// decrement itself is guarded too (an unguarded -1 would double-panic
	// during the unwind and lose both panics).
	var metricsHost string
	if c.metricsRecorder != nil {
		metricsHost = metricsHostFor(r)
		safeRecordActiveDelta(c.metricsRecorder, c.logger, method, metricsHost, 1)
		defer safeRecordActiveDelta(c.metricsRecorder, c.logger, method, metricsHost, -1)
	}

	// === Context: injected values (11-api §8.1/§8.2, conditional per D-21),
	// then the total timeout as the outermost layer (11-api §8.4). The
	// per-attempt value and requestTimeout layers are built by the retry
	// loop (retry.go newAttemptContext), never here (11-api §8.3). ===
	ctx := r.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = injectRequestValues(ctx, c, r)

	ctx, cancelTotal := withTotalTimeout(ctx, c)
	// The total cancel fires from this defer on EVERY exit except the
	// streaming final-return path: there the tail below transfers it onto
	// the response (totalCancelHeld) so the handed-off RawBody stays
	// readable, and its Close fires the cancel (P0 streaming-timeout fix,
	// 12-perf §3.1). The flag is written before the return is reached, so
	// the deferred check sees the settled value. When the streaming tail
	// skips the transfer because the total ctx already died (P2-1 guard
	// below), this defer still fires cancelTotal — an idempotent no-op on
	// a done context (its timer was stopped by the parent propagation);
	// the full no-leak argument lives with that guard.
	totalCancelHeld := false
	defer func() {
		if !totalCancelHeld {
			cancelTotal()
		}
	}()

	// runAttempt is the single-attempt pipeline (10-arch §7). Per hook spec
	// §5.1.2 the per-attempt chain is encode(HK-008) → HK-001 → HK-010 →
	// RoundTrip → buffer → HK-002; every attempt re-runs it in full (15-eco
	// §2.4 invariant 1: auth refresh / signature recompute rely on this). The
	// decode stage (HK-009), HK-011 and the errorOnNon2xx decision are NOT
	// here — they run once in execute's tail after the loop exits (§5.1.2 step
	// 14a/14b; P1-2). The loop passes the fresh per-attempt context in;
	// runAttempt MUST NOT layer timeouts, evaluate HK-004, fire HK-005, decode
	// or apply errorOnNon2xx itself (retry.go / execute contract).
	runAttempt := func(ctx context.Context) (*Response, error) {
		// === Encoding stage (HK-008): r.body → r.bodyBytes ===
		if err := r.encodeBody(ctx); err != nil {
			return newResponse(r, nil, nil, time.Time{}, err), err
		}

		// Request body limit (T-100): short-circuit before anything is sent.
		// Streaming bodies have no knowable length and are sent as-is, so the
		// limit applies to buffered representations only.
		if c.requestBodyLimit > 0 && !r.isBodyStream && int64(len(r.bodyBytes)) > c.requestBodyLimit {
			limitErr := errors.New("resty: request body size " + strconv.Itoa(len(r.bodyBytes)) +
				" exceeds limit " + strconv.FormatInt(c.requestBodyLimit, 10))
			return newResponse(r, nil, nil, time.Time{}, limitErr), limitErr
		}

		// === HK-001 OnBeforeRequest (hook spec §5.1.2 step 7): client-level
		// then request-level in registration order; an error short-circuits
		// wrapped as *HookError (hook_engine.go) and aborts the attempt. It
		// runs BEFORE the *http.Request is built (step 8), so every *Request
		// mutation (SetHeader, SetBody, cookies, ...) is reflected in the
		// build product (§3.2.1, D-25). Short-circuit cleanup (§5.4.3
		// "短路未发送"): no wire request exists yet, so the only engine-owned
		// resource is the pending request body — an open stream is closed
		// exactly like the built httpReq.Body is closed on the post-build
		// short-circuit paths (T-61/T-63).
		r.rawRequest = nil // this attempt's native request is not built yet
		if err := c.dispatchRequestHooks(ctx, r); err != nil {
			closePendingRequestBody(r)
			return newResponse(r, nil, nil, time.Time{}, err), err
		}

		// HK-001 replaced the raw body object (req.SetBody, §3.2.1): the
		// engine MUST re-encode it before the build (§5.1.2 step 7 "若
		// Body/ContentType 被替换 → 回到 6 重新编码"). A body set as raw
		// bytes or as a stream skips this stage, matching the first pass.
		if r.body != nil {
			if err := r.encodeBody(ctx); err != nil {
				closePendingRequestBody(r)
				return newResponse(r, nil, nil, time.Time{}, err), err
			}
		}
		// The limit re-check (T-100) runs unconditionally after HK-001: a
		// hook may also replace the body with raw bytes (SetBody([]byte/
		// string)) or a form payload (SetFormData*), both of which land in
		// bodyBytes with r.body == nil — the former r.body != nil guard
		// skipped exactly those. Streaming bodies stay exempt, mirroring the
		// first-pass check above.
		if c.requestBodyLimit > 0 && !r.isBodyStream && int64(len(r.bodyBytes)) > c.requestBodyLimit {
			limitErr := errors.New("resty: request body size " + strconv.Itoa(len(r.bodyBytes)) +
				" exceeds limit " + strconv.FormatInt(c.requestBodyLimit, 10))
			closePendingRequestBody(r)
			return newResponse(r, nil, nil, time.Time{}, limitErr), limitErr
		}

		// === Build *http.Request (hook spec §5.1.2 step 8: finalization
		// with the header merge; it runs after HK-001 so the hook mutations
		// reach the wire) ===

		// URL resolution: {path} params → base URL join → query append. It
		// runs per attempt AFTER HK-001, so SetPathParam/SetQueryParam
		// mutations made by a hook are reflected in the built URL (§3.2.1
		// "会重建 URL Query", D-25); with zero hooks and a single attempt the
		// cost is identical to the former once-per-execute resolution.
		finalURL := r.resolveURL(url)

		var bodyReader io.Reader
		// Multipart-only state (M3-06): the engine-owned pipe reader needs an
		// explicit Close when the attempt aborts BEFORE the http.Request takes
		// ownership (NewRequest failure), and the build-time-boundary
		// Content-Type is applied to the wire request right after the build.
		var multipartPipe *io.PipeReader
		var multipartContentType string
		switch {
		case r.isMultipart():
			// The multipart representation wins over every other body
			// (11-api §3.2, request.go body contract): streamed through an
			// io.Pipe, never buffered (T-182), unknown length → net/http
			// frames it chunked. The pipe reader is an io.ReadCloser, so
			// NewRequest installs it as Body verbatim and net/http's close on
			// every completion/abort path unblocks the writer goroutine
			// (request_multipart.go ownership contract).
			//
			// Winning also means displacing: a stream body set alongside the
			// multipart parts (SetBodyStream + any multipart setter, any
			// order) is dropped here — release it BEFORE the overwrite (F-4,
			// SetBodyStream ownership contract: close ownership passed to the
			// engine when the attempt started). nil bodyStream — the
			// parts-only case — makes this a no-op.
			closePendingRequestBody(r)
			multipartPipe, multipartContentType = r.newMultipartBody()
			bodyReader = multipartPipe
			// From build time on the body IS a non-replayable stream: keep
			// the flag/field pair consistent so every generic stream site
			// (body-limit skip, curl rendering, closePendingRequestBody)
			// keys off the right state.
			r.bodyStream, r.isBodyStream = multipartPipe, true
		case r.isBodyStream:
			// Sent as-is without buffering; unknown length → chunked (11-api
			// §3.2). Non-replayable: the retry loop short-circuits a stream
			// body when retries are enabled (ErrBodyStreamNoRetry).
			bodyReader = r.bodyStream
		case r.bodyBytes != nil:
			// *bytes.Reader gives net/http the exact ContentLength and a GetBody
			// snapshot for free, making the body replayable across retries
			// (T-139/T-140, 12-perf §7.2) without retaining an extra copy. A
			// fresh reader per attempt rewinds the shared encoded bytes.
			bodyReader = bytes.NewReader(r.bodyBytes)
		}

		// === TraceInfo injection (M3-05, 13-obs §4.2): a fresh per-attempt
		// clientTrace is constructed ONLY when the request opted in via
		// EnableTraceInfo — the disabled default never constructs one and
		// stays allocation-free (T-131, 12-perf §1.2). Each attempt collects
		// independently (clientTrace carries atomic state and MUST NOT be
		// pooled or reused, 12-perf §2.3); r.attempt was stamped by the retry
		// loop before this frame ran. The trace rides in the attempt context
		// so RoundTrip observes it (13-obs §4.2 injection flow).
		var trace *clientTrace
		if r.enableTrace {
			trace = &clientTrace{}
			trace.attempt = r.attempt
			r.traceInfo = trace
			ctx = httptrace.WithClientTrace(ctx, trace.buildClientTrace())
		}

		httpReq, err := http.NewRequestWithContext(ctx, method, finalURL, bodyReader)
		if err != nil {
			// The attempt has started, so close ownership of the pending body
			// already belongs to the engine (request_body.go SetBodyStream
			// contract, hook spec §5.4.3 "短路未发送"): release it through the
			// same single helper the pre-build short-circuit paths use (P2-2 —
			// the former multipart-only branch leaked a user stream on this
			// path). It covers the engine-owned multipart pipe as well: the
			// build stage installed it as r.bodyStream, and io.PipeReader.Close
			// is idempotent, so closing it here unblocks the writer goroutine
			// exactly like the former explicit call (goleak-clean, ownership
			// contract in request_multipart.go).
			closePendingRequestBody(r)
			return newResponse(r, nil, nil, time.Time{}, err), err
		}

		// The multipart Content-Type — carrying the boundary generated at
		// build time (11-api §3.2) — is applied BEFORE the dst-wins header
		// merges, so neither request- nor client-level defaults can replace
		// the boundary the wire body is actually framed with.
		if multipartContentType != "" {
			httpReq.Header.Set("Content-Type", multipartContentType)
		}

		// Headers: request-level values first, client-level defaults fill the
		// gaps (dst-wins merge, T-97); values are copied, never aliased.
		mergeHeaders(httpReq.Header, r.header)
		// C2 (ERC3): the automatic Content-Type a body setter deferred into
		// the pending field materializes HERE — between the two merges — so
		// it overrides client-level defaults exactly like a request-level
		// value would, while an explicit request-level Content-Type (present
		// on httpReq.Header after the first merge) keeps it suppressed. The
		// multipart boundary set above wins the same way. The application
		// runs per attempt and the pending value is never cleared here, so
		// retried attempts rebuild the byte-identical wire header (T-139).
		if r.autoContentType != "" && httpReq.Header.Get("Content-Type") == "" {
			httpReq.Header.Set("Content-Type", r.autoContentType)
		}
		mergeHeaders(httpReq.Header, c.headers)

		// Cookies: client-level defaults first, then request-level additions.
		for _, ck := range c.cookies {
			httpReq.AddCookie(ck)
		}
		for _, ck := range r.cookies {
			httpReq.AddCookie(ck)
		}

		// The native request is exposed to HK-010 hooks via this field; the
		// retry loop also reads it back for the GetBody-broken check (retry.go
		// owns that check — the pipeline MUST NOT duplicate it).
		r.rawRequest = httpReq

		// === SSRF gate arming (hook spec §5.1.2 step 9, §7.1): with
		// SetAllowHostOverride(false) — opt-in, the default is true (D-37,
		// hook spec §7.1 "默认 true") — the engine re-checks after HK-010 ran
		// and before RoundTrip that the final host did not deviate from the
		// original target. The baseline is captured here, before HK-010 — the
		// only hook point that sees the wire URL — gets the request (HK-001
		// already ran, before the build, and never sees httpReq). The gate
		// requires a registered hook (hasAnyHook): with zero hooks nothing can
		// rewrite the URL, so the zero-hook hot path skips the check entirely
		// (G-08, 12-perf §5.1). With the default SetAllowHostOverride(true)
		// the re-check is skipped and hook rewrites are honored (§7.1).
		recheckHost := !c.allowHostOverride && hasAnyHook(c, r)
		var originalHost string
		if recheckHost {
			originalHost = httpReq.URL.Host
		}

		// === HK-010 OnRequestBuilt: the wire escape hatch, registration
		// order; on short-circuit the engine MUST also close httpReq.Body
		// (12-perf §3.1 exit-path table, hook spec §5.1.2 step 9).
		if err := c.dispatchRawRequestHooks(ctx, r, httpReq); err != nil {
			if httpReq.Body != nil {
				_ = httpReq.Body.Close()
			}
			return newResponse(r, nil, nil, time.Time{}, err), err
		}

		// === Host re-check (hook spec §5.1.2 step 9, §7.1 — the last SSRF
		// gate): a hook rewrote httpReq.URL.Host while
		// SetAllowHostOverride(false) is in effect → short-circuit with an
		// error + logr.Error(); the request MUST NOT be sent (T-31/T-46).
		// The built body is closed exactly like on the HK-010 short-circuit
		// path (12-perf §3.1 exit-path table). The error is engine-level
		// (contract C-01): HK-003 fires on the final failure exit of
		// execute, and HK-004 MAY still retry the attempt (each retry
		// re-runs the full pipeline including this gate).
		if recheckHost && httpReq.URL.Host != originalHost {
			hostErr := fmt.Errorf("resty: host override rejected: hook rewrote the request host from %q to %q while SetAllowHostOverride(false) is in effect (SSRF guard)", originalHost, httpReq.URL.Host)
			c.logger.Error(hostErr, "resty: host override rejected")
			if httpReq.Body != nil {
				_ = httpReq.Body.Close()
			}
			return newResponse(r, nil, nil, time.Time{}, hostErr), hostErr
		}

		// === Debug output (M3-05, 13-obs §5.1/§5.3): the request summary and
		// the equivalent curl command flow to the client logger at V(1)
		// (§5.1 "MUST 输出到 Client 的 logger（V(1) 级别）"). Effective debug
		// is the OR of the request- and client-level switches (§5.3 request
		// level overrides client level; task contract r.debug || c.debug) and
		// debug mode auto-enables the curl output (§5.3 "自动启用
		// EnableCurlOutput"). The build is final here — HK-010 ran and the
		// SSRF re-check passed — so the rendering shows exactly what goes on
		// the wire. Cold path (roadmap §9.1 rule 1 exempts debug mode): with
		// the flags off the cost is two bool reads, and the rendering itself
		// additionally hides behind the V(1).Enabled() gate (§2.4).
		if effDebug := r.debug || c.debug; (effDebug || r.curlOutput) && c.logger.V(1).Enabled() {
			v1 := c.logger.V(1)
			if effDebug {
				// §5.3 request summary: method, URL, body size, content type;
				// the (redacted) headers are carried by the curl artifact
				// below, which debug mode always emits (§5.3). Field names
				// per the §2.3 whitelist.
				v1.Info("resty: request",
					"method", method,
					"url", redactedURLString(httpReq.URL),
					"body_size", len(r.bodyBytes),
					"content_type", httpReq.Header.Get("Content-Type"))
			}
			// Streaming bodies render without the -d flag: their bytes are
			// unknown here and MUST NOT be consumed (formatCurlCommand
			// contract: nil body). Sensitive headers are redacted inside
			// formatCurlCommand via redactHeader/sensitiveHeaders (§2.5).
			var curlBody []byte
			if !r.isBodyStream {
				curlBody = r.bodyBytes
			}
			v1.Info(formatCurlCommand(httpReq, curlBody))
		}

		// === RoundTrip ===
		// Dispatch always goes through httpClient.Do so that redirect and
		// cookie-jar semantics apply (10-arch §7: transport layer →
		// http.Client.Do) on top of the HK-007 chain frozen by Build.
		// roundTripStart brackets the Do call so Response.Elapsed() can report
		// the per-attempt RoundTrip duration (hook spec §4.2.3). time.Now
		// carries a monotonic reading, so the elapsed subtraction further
		// below is immune to wall-clock adjustments and allocates nothing
		// (G-08: no B1/B3 alloc delta).
		roundTripStart := time.Now()
		rawResp, err := c.httpClient.Do(httpReq)
		// receivedAt is stamped when the round trip returns, so body buffering
		// time is not counted (response.go newResponse contract). receivedNow
		// keeps the monotonic reading for the elapsed subtraction; receivedAt
		// is its UTC wall-clock form stored on the Response.
		receivedNow := time.Now()
		receivedAt := receivedNow.UTC()
		if err != nil {
			// Engine-level failure: no usable response (contract C-01). net/http
			// guarantees any body on this path is already closed, so no cleanup
			// is required here. HK-003 fires once on the final failure exit of
			// execute, not per attempt (hook spec §5.4.1).
			return newResponse(r, nil, nil, time.Time{}, err), err
		}

		// === Body buffering ===
		// Single cleanup point (12-perf §3.1, contract C-08): the cleanup defer
		// is registered here — after the body is buffered, at the first point
		// where the remaining-body state is known. No exit path exists between
		// the RoundTrip error return above (net/http has already closed that
		// body) and this point, so every subsequent exit of this attempt stays
		// covered. Streaming mode (SetDoNotParseResponse) transfers close
		// responsibility to the caller via RawBody and MUST NOT close here
		// (04-conv F08, roadmap §9.9); on a retry the loop performs the only
		// drain instead.
		// (M3-05 note: the active-requests gauge does NOT join this per-attempt
		// cleanup defer — it decrements exactly once per logical request on the
		// execute-level defer, so retries and the defer-less streaming mode can
		// never unpair the +1/-1, T-173.)
		var body []byte
		var truncated bool
		if !r.doNotParseResponse {
			body, truncated, err = bufferResponseBodyTruncated(rawResp, c.responseBodyLimit)
			if err != nil {
				// Read failure: drain synchronously BEFORE the return value is
				// built, so cleanup still precedes notification (12-perf §3.1)
				// and the connection stays reusable.
				drainAndClose(rawResp.Body)
				return newResponse(r, rawResp, nil, receivedAt, err), err
			}
			if truncated {
				// The truncation probe read limit+1 bytes, so the source body
				// still carries a remainder — drain conservatively.
				defer drainAndClose(rawResp.Body)
			} else {
				// Success without truncation: ReadFrom returned on EOF, so the
				// source is fully exhausted (CL>0 read to EOF, chunked EOF, or
				// CL==0 NoBody). A bare Close skips the io.CopyN LimitReader
				// allocation a zero-byte drain would make — one heap allocation
				// less per request (the closure form does not escape). Connection
				// reuse is unaffected: the body ended on EOF, exactly the state
				// net/http pools connections in.
				defer func() { _ = rawResp.Body.Close() }()
			}
		}

		// The Response is constructed before HK-002 so the hooks observe the
		// buffered body (hook spec §5.1.2 step 11); its err slot is still
		// nil — the decode outcome travels via HK-011's arguments and, on
		// failure, is recorded on the Response below before it is returned.
		resp := newResponse(r, rawResp, body, receivedAt, nil)
		// Buffer-limit truncation report (hook spec §5.3 "超限截断并置
		// resp.Truncated() == true", T-101); false in streaming mode where
		// nothing is buffered.
		resp.truncated = truncated
		// RoundTrip duration for Response.Elapsed() (hook spec §4.2.3),
		// measured from the monotonic readings bracketing httpClient.Do. Set
		// before HK-002 fires so OnAfterResponse hooks observe a settled
		// value (UC-02/UC-03 latency observation).
		resp.elapsed = receivedNow.Sub(roundTripStart)

		// === TraceInfo snapshot (M3-05, 13-obs §4.5 timing guarantees):
		// taken after RoundTrip returned and the body was buffered, and
		// BEFORE HK-002 fires so OnAfterResponse hooks already observe
		// resp.TraceInfo(). The snapshot is an immutable value copy — no
		// concurrent access to the live collector escapes. Tracing disabled:
		// one nil check, zero cost (13-obs §4.2).
		if trace != nil {
			resp.traceInfo = trace.snapshot()
		}

		// === Debug response dump (M3-05, 13-obs §5.3: status_code, headers,
		// body digest at V(1)). The dump shows the wire response BEFORE
		// HK-002 may replace the buffered body via SetBodyOverride. §2.5:
		// sensitive response headers are redacted (redactHeader) and the body
		// digest is capped at 512 bytes — full bodies MUST NOT reach the log
		// and the digest renders only in debug mode. Streaming mode carries
		// no buffered body: headers only. Cold path behind the flag reads and
		// the V(1).Enabled() gate (§2.4, roadmap §9.1 rule 1).
		if r.debug || c.debug {
			if v1 := c.logger.V(1); v1.Enabled() {
				v1.Info(renderDebugResponse(rawResp, body))
				if trace != nil {
					// §5.3 TraceInfo row: the full timing breakdown joins the
					// debug output when EnableTraceInfo is on as well.
					v1.Info(renderTraceInfo(resp.traceInfo))
				}
			}
		}

		// === HK-002 OnAfterResponse: reverse order by default
		// (SetReverseResponseHooks(false) switches to registration order);
		// an error short-circuits after the cleanup defer is in place, so
		// the body is closed when this attempt frame returns and HK-003
		// (fired by execute on the final error) observes a cleaned-up
		// response (12-perf §3.1, T-05).
		if err := c.dispatchResponseHooks(ctx, r, resp); err != nil {
			return resp, err
		}

		// The attempt pipeline ends here. Per hook spec §5.1.2 the decode stage
		// (HK-009, step 14b), the HK-011 dispatch and the SetErrorOnNon2xx
		// status-error decision (step 14a) all run ONCE, AFTER the retry loop
		// exits, in execute's tail — never per attempt (P1-2 fix; §4.1.1 HK-011
		// idempotency "重试轮次内不触发——解码仅在退出重试循环后执行"). HK-004
		// (step 12, loop-owned) therefore evaluates this resp UNDECODED, so
		// Result()/Error() read nil there (§4.2.3 HK-004 row; the resp.decoded
		// gate of D-32 stays unset until the post-loop decode). The buffered
		// body — including any HK-002 SetBodyOverride (§3.2.2) — travels on
		// resp.body for the post-loop decode stage to consume.
		return resp, nil
	}

	// === Retry loop (retry.go executeWithRetry): HK-004 decides, HK-005
	// notifies, ErrRetryExhausted/ErrBodyStreamNoRetry sentinels and the
	// backoff waits are all loop-owned (10-arch §4.8). The loop returns the
	// final UNDECODED response plus any engine-level attempt error. ===
	resp, err := c.executeWithRetry(ctx, r, runAttempt)

	// === Streaming cancel-ownership transfer (P0 streaming-timeout fix) ===
	// net/http binds the handed-off RawBody's readability to the wire
	// request's LIVE context, so a streaming final response MUST NOT have
	// its timeout contexts canceled at execute's return — that used to
	// silently truncate every subsequent read (partial data, err == nil,
	// status 200; 12-perf §3.1 streaming row: the engine MUST NOT close nor
	// invalidate the body). The total cancel joins the per-attempt cancel
	// the retry loop already transferred (releaseAttemptCancel), and the
	// wrapped body's Close fires them all (heldCancelBody — the user-facing
	// ownership contract, 04-conv F08). The WithTimeout deadlines are
	// PRESERVED (11-api §8.4): the budget covers the whole read window,
	// expiring a body read too slowly, and a body never closed is released
	// at the latest when the deadline fires. Error returns carrying a live
	// streaming response (retry exhaustion, HK-002 short-circuit,
	// errorOnNon2xx) are wrapped as well: the caller MUST check RawBody()
	// and close it there too (RawBody GoDoc). The wrapper allocates on this
	// streaming path only — the buffered hot path stays untouched (12-perf
	// §6.2).
	//
	// P2-1 (dead-ctx guard): the transfer and wrap apply ONLY while the
	// total context is still live. When ctx already died — the total
	// timeout expired or the parent was canceled, e.g. during a backoff
	// wait — retry.go returns (resp, ctxErr) AFTER the loop's step-13a
	// drainAndClose already drained and closed the discarded attempt body
	// (the loop is the only closer of a discarded response, hook spec
	// §5.4.4). Wrapping that CLOSED body in heldCancelBody would hand the
	// caller a wrapper masquerading as a caller-owned LIVE body (the RawBody
	// ownership contract) — a state fork against every other streaming
	// error path (HK-002 short-circuit, retry exhaustion), whose bodies
	// stay open and readable. The dead-ctx return keeps the body exactly
	// as the loop left it: closed, honestly unusable, with err carrying
	// the ctx error the caller must check anyway (RawBody GoDoc documents
	// this cancellation caveat).
	//
	// Resource safety of skipping the transfer: totalCancelHeld stays
	// false, so the deferred cancelTotal below fires — an idempotent no-op
	// on an already-done context (context.CancelFunc is safe to call after
	// Done), and a WithTimeout layer's timer was already stopped by the
	// propagation that made ctx.Err() non-nil (a done parent synchronously
	// cancels its children). The attempt-layer cancels are settled by the
	// loop before the wait: fired directly (step 13a) or — on the earlier
	// ctx-dead return of retry.go — transferred onto resp.heldCancel,
	// where staying unfired is equally safe (the child ctx was canceled by
	// parent propagation, timers stopped). No leak either way.
	if r.doNotParseResponse && resp.rawResponse != nil && ctx.Err() == nil {
		resp.heldCancel = append(resp.heldCancel, cancelTotal)
		totalCancelHeld = true
		resp.rawResponse.Body = &heldCancelBody{
			ReadCloser: resp.rawResponse.Body,
			cancels:    resp.heldCancel,
		}
	}

	// === Post-loop final-response processing (hook spec §5.1.2 step 14) ===
	// The decode stage (HK-009), HK-011 and the SetErrorOnNon2xx decision all
	// run ONCE here, after the retry loop exits — never per attempt (P1-2 fix;
	// §4.1.1 HK-011 idempotency, §5.1.2 step 12 precedes 14b). They are gated
	// on err == nil: step 14's YES branch (a loop engine error) returns
	// straight to HK-003 without decoding.

	// Step 14a: SetErrorOnNon2xx — a non-2xx final status becomes an engine
	// error, checked BEFORE the decode step (14b) so a status error short-
	// circuits decoding (§5.1.2 step 14a). The Response stays authoritative
	// for the status itself (IsError); the error is NOT stored in Response.err
	// (HTTP status errors are excluded there by the response.go contract).
	// This runs post-loop, so the statusErr is built after the retry budget is
	// spent and is not itself subject to the loop's ErrRetryExhausted wrap
	// (which only wraps loop-generated engine errors, retry.go step 12 cap).
	if err == nil && c.errorOnNon2xx && resp.rawResponse != nil {
		if sc := resp.rawResponse.StatusCode; sc < 200 || sc > 299 {
			err = errors.New("resty: unexpected response status: " + resp.rawResponse.Status)
			// Honest skip flag (batch-C C2): the status error short-circuits
			// the step-14b decode — the short-circuit ORDER is the specified
			// behavior (hook spec §5.1.2 step 14a) and stays untouched — so
			// HK-009 never runs and HK-011 never fires; DecodeSkipped() MUST
			// report the skipped decode (HK-011 contract, spec §4.1.1) instead
			// of a dishonest false.
			resp.decodeSkipped = true
		}
	}

	// Step 14b: decode (HK-009) + HK-011, exactly once on the final response.
	// Skipped when a loop error or the step-14a status error is already set
	// (§5.1.2: the YES branch and 14a both return before decoding). A decode
	// failure returns *CodecError after firing HK-011(result=nil, err) inside
	// decodeFinalResponse, matching step 14b's failure order.
	if err == nil {
		err = c.decodeFinalResponse(ctx, r, resp)
	}

	if err != nil {
		// === HK-003 OnError: exactly once, on the final failure exit ===
		// The error is already final and wrapped (11-api §7.4 rule 4 — e.g.
		// *HookError, *CodecError or the ErrRetryExhausted wrap), and every
		// per-attempt cleanup defer has already run (12-perf §3.1: cleanup
		// precedes notification). No ctx check: cancellation itself is an
		// HK-003 trigger (hook spec §4.1.1, T-35). Success — including a
		// streaming success whose body the caller owns — never fires it.
		//
		// The resp argument (hook spec §4.3.2/B.3, T-27): a nil resp is
		// passed when no HTTP response was ever received — transport error,
		// ctx cancellation, HK-001/HK-010 short-circuit, encode/build
		// failures, all marked by rawResponse == nil on the contract-C-01
		// placeholder. The response-carrying paths (HK-002 short-circuit,
		// decode failure, errorOnNon2xx, body-buffering failure) pass the
		// actual resp.
		var hookResp *Response
		if resp != nil && resp.rawResponse != nil {
			hookResp = resp
		}
		c.notifyError(ctx, r, hookResp, err)

		// M3-05: the final-failure Error line (13-obs §2.2: Error fires ONLY
		// here — on the unrecoverable result handed to the user — and never
		// on intermediate retry failures; cleanup and HK-003 already ran,
		// §5.4.1). Sink-gated per §2.1 so the discard logger never pays the
		// kv construction; field names per the §2.3 whitelist. startedAt is
		// always set under this gate (a non-nil sink implies the entry clock
		// read happened). Cold path: failure exits only.
		if c.logger.GetSink() != nil {
			c.logger.Error(err, "request failed",
				"method", method,
				"url", finalRequestURL(r),
				"host", metricsHostFor(r),
				"status_code", resp.StatusCode(),
				"attempt", r.attempt,
				"duration_ms", float64(time.Since(startedAt).Microseconds())/1000.0)
		}
	}

	// M3-05: RecordRequest — exactly once at the final exit of the logical
	// request, carrying the total duration INCLUDING every retry and backoff
	// wait (metrics.go GoDoc: "the final result of one complete request,
	// including all of its retries"). statusCode reads 0 when no response
	// was ever received (nil-safe getter, A2). nil recorder: one check, no
	// call (T-171/T-172/T-175 anchor). P2-2: the call runs behind the
	// engine recover guard — the -1 gauge defer registered at the entry is
	// already armed here, so an unguarded recorder panic would unwind
	// through that decrement as well (double-panic risk, see metrics.go).
	if c.metricsRecorder != nil {
		safeRecordRequest(c.metricsRecorder, c.logger, method, metricsHost, resp.StatusCode(), time.Since(startedAt), err)
	}

	// M3-05: the V(1) request-summary line of 13-obs §2.2 ("request
	// completed") on the non-error exit — HTTP error statuses included, they
	// are not engine failures (contract C-01); the failure exit is covered
	// by the Error line above and MUST NOT double-log at V(1). Level-checked
	// BEFORE any parameter construction (§2.4); fields per the §2.3
	// whitelist. body_size reads 0 in streaming mode (nothing is buffered).
	if err == nil {
		if v1 := c.logger.V(1); v1.Enabled() {
			v1.Info("request completed",
				"method", method,
				"url", finalRequestURL(r),
				"status_code", resp.StatusCode(),
				"duration_ms", float64(time.Since(startedAt).Microseconds())/1000.0,
				"body_size", len(resp.body),
				"content_type", resp.Header().Get("Content-Type"))
		}
	}
	return resp, err
}

// injectRequestValues layers the engine context values onto ctx (11-api
// §8.1/§8.2) — only when they have a potential consumer (decision D-21, see
// contextValuesEnabled and hasAnyHook). Without one, ctx is returned
// untouched: the exported getters already fall back to ""/zero/Discard when
// their keys are absent (context.go contract), so the gated injection is
// observationally identical while the zero-configuration hot path stays
// allocation-free (12-perf §5.1: zero-hook vs stdlib delta == 0 hard
// assertion).
//
// The optional r extends the D-21 gate with the request-level hook
// registries: hooks read the getters from their ctx parameter
// (T-161~T-164), so a request carrying only request-level hooks is still a
// consumer. The engine passes the request it is executing; the variadic
// form keeps the historical two-argument call valid (gate then covers
// client-level state only) and allocates nothing — the callee never leaks
// the slice, so it stays on the caller's stack.
//
// When enabled, the logical request ID (shared by all retry attempts) and
// the UTC start time are always injected together in one *engineValues behind
// a single context key (decision O4); the client name and the engine logger
// keep their per-value zero-cost omissions (the getters report the same
// results when the keys are absent).
//
// Value types are fixed by the context.go contract: *engineValues (request ID
// + UTC start time) / string (client name) / logr.Logger (injected via
// logr.NewContext so third-party code reading logr.FromContext observes the
// same logger).
func injectRequestValues(ctx context.Context, c *Client, r ...*Request) context.Context {
	var req *Request
	if len(r) > 0 {
		req = r[0]
	}
	if !contextValuesEnabled(c) && !hasAnyHook(c, req) {
		return ctx
	}
	// O4: the request ID and the UTC start time travel together in one heap
	// struct behind a single context key, collapsing the two historical
	// valueCtx layers into one — a hooked request pays one WithValue plus one
	// &engineValues allocation (and nextRequestID's FormatUint string) instead
	// of two WithValue calls with two separate boxings. The attempt context
	// (retry.go newAttemptContext) is deliberately NOT merged: per-attempt
	// freshness is the T-162 contract.
	ctx = context.WithValue(ctx, ctxKeyEngineValues, &engineValues{
		id:        nextRequestID(),
		startedAt: time.Now().UTC(),
	})
	if c.name != "" {
		ctx = context.WithValue(ctx, ctxKeyClientName, c.name)
	}
	if !c.logger.IsZero() {
		ctx = logr.NewContext(ctx, c.logger)
	}
	return ctx
}

// contextValuesEnabled reports whether the engine context values
// (RequestID/StartedAt/Attempt/ClientName/Logger) have any potential
// consumer (decision D-21): a named client, a configured (non-discard)
// logger, debug mode, or any registered hook (M2-08 extension — hooks are
// the primary getter consumers, T-161~T-164). The hook arm is client-level
// only; the other call site of this gate — retry.go newAttemptContext — ORs
// in hasAnyHook(c, r), so request-level-only registrations receive the
// per-attempt value as well (M2-08 KF-3, T-162). The check is a chain
// of length tests — zero allocations, no locks (G-08).
func contextValuesEnabled(c *Client) bool {
	return c.name != "" || !c.logger.IsZero() || c.debug || hasAnyHook(c, nil)
}

// hasAnyHook reports whether any extension point is registered on the
// client or — when r is non-nil — on the request (the D-21 gate extension,
// M2-08). Covered registries: the client-level hook slices (HK-001/002/
// 003/005/006/010/011), the HK-004 retry conditions and the HK-007
// transport wrappers, plus all seven request-level slices (HK-001/002/003/
// 004/005/010/011). The report is a pure chain of len tests: no locks, no
// map access, no allocation (G-08), so the zero-hook hot path pays a few
// predictable branches and keeps injecting nothing (12-perf §5.1).
func hasAnyHook(c *Client, r *Request) bool {
	if len(c.onBeforeRequest) > 0 || len(c.onRequestBuilt) > 0 ||
		len(c.onAfterResponse) > 0 || len(c.onError) > 0 ||
		len(c.onRetry) > 0 || len(c.onPanic) > 0 || len(c.onAfterDecode) > 0 ||
		len(c.retryConditions) > 0 || len(c.transportWrappers) > 0 {
		return true
	}
	if r == nil {
		return false
	}
	return len(r.reqOnBeforeRequest) > 0 || len(r.reqOnRequestBuilt) > 0 ||
		len(r.reqOnAfterResponse) > 0 || len(r.reqOnError) > 0 ||
		len(r.reqRetryConditions) > 0 || len(r.reqOnRetry) > 0 ||
		len(r.reqOnAfterDecode) > 0
}

// resolveURL turns the raw url argument of the execution methods into the
// final request URL: {name} path parameters are substituted first (T-110),
// the result is joined with the client base URL (an absolute url bypasses
// the join, T-95/T-96), and merged query parameters are appended last.
func (r *Request) resolveURL(rawURL string) string {
	c := r.client
	u := buildURL(c.baseURL, applyPathParams(rawURL, r.pathParams))
	return appendQuery(u, c.queryParams, r.queryParams)
}

// appendQuery encodes the merged query parameters onto u. Request-level
// values win over client-level defaults for the same key (mirrors the
// dst-wins header merge, T-97). The separator degrades from "?" to "&" when
// u already carries a query, and a fragment stays the LAST component — the
// parameters are spliced in before '#' (RFC 3986 §3.5). With no parameters
// u is returned unchanged and without allocating (B1 budget).
func appendQuery(u string, clientParams, reqParams url.Values) string {
	if len(clientParams) == 0 && len(reqParams) == 0 {
		return u
	}
	var merged url.Values
	switch {
	case len(clientParams) == 0:
		merged = reqParams
	case len(reqParams) == 0:
		merged = clientParams
	default:
		merged = make(url.Values, len(clientParams)+len(reqParams))
		for k, v := range clientParams {
			merged[k] = v
		}
		for k, v := range reqParams {
			merged[k] = v // request-level wins
		}
	}
	encoded := merged.Encode()
	if encoded == "" {
		return u
	}
	// A fragment MUST stay the last component (RFC 3986 §3.5; batch-C C3):
	// appending after "#frag" would silently swallow the parameters into the
	// fragment (server-side RawQuery stays empty), so the query is spliced in
	// BEFORE the fragment. The fragment-free path keeps its former
	// byte-identical output (strings.Cut reports hasFrag == false).
	base, frag, hasFrag := strings.Cut(u, "#")
	sep := "?"
	if strings.Contains(base, "?") {
		sep = "&"
	}
	if hasFrag {
		frag = "#" + frag
	}
	return base + sep + encoded + frag
}

// encodeBody routes a pending r.body value through the Encoder registered
// for the effective request Content-Type (HK-008, encoding stage of 10-arch
// §7) and stores the result in r.bodyBytes, restoring the exclusive body
// representation invariant (request.go: exactly one of body / bodyBytes /
// bodyStream is populated; retry replays then reuse the encoded bytes
// without re-allocating, T-145). A body already in its final representation
// (pass-through bytes, stream, or none) skips the stage entirely — and so
// does any request carrying multipart parts: the multipart representation
// wins over the pending body (request.go body contract, M3-06), which is
// therefore never encoded nor sent, and the Codec stage is bypassed like
// every dedicated route (roadmap §9.16).
//
// The effective Content-Type resolves request header → pending automatic
// value (C2: SetJSONBody / SetFormData* defer it into the request-level
// field; an explicit header value suppresses the pending one at the setter
// already, so the two never compete here) → client default → JSON (T-103);
// lookup normalization is the registry's job (C-02). A registry miss or a
// codec failure short-circuits as *CodecError with the raw error in Err
// (C3: never fall back silently; error_codec.go GoDoc). A panicking encoder
// is recovered by the safeCallEncoder guard frame (hook spec §4.3.5, T-128):
// HK-006 fires with the raw value first, then the failure surfaces as
// *CodecError{Panicked:true} and the caller short-circuits — the request is
// never sent. ctx carries the executing attempt context so HK-006 observes
// the injected request values.
//
// When the resolution falls through to the JSON default, the resolved value
// is written back onto r.header: encoding runs to completion only on the
// first attempt — later attempts replay r.bodyBytes and skip this stage —
// so a Content-Type applied per attempt at build time would be lost on
// retries. Persisting it here keeps every attempt's wire request
// byte-identical, headers included (T-139). The pending automatic value
// needs no write-back: it survives on the request and the build stage
// re-applies it on every attempt (middleware.go merge region). Raw
// pass-through bodies ([]byte/string/form) never reach this stage and
// therefore never get an automatic Content-Type (T-104/T-105).
func (r *Request) encodeBody(ctx context.Context) error {
	if r.body == nil {
		return nil
	}
	// Multipart wins over a pending body (see GoDoc): never encode bytes
	// that the body selection will not send — and never let a codec failure
	// short-circuit a request whose wire body is the multipart stream. After
	// the nil check so the bodiless hot path pays nothing (G-08).
	if r.isMultipart() {
		return nil
	}
	c := r.client

	contentType := r.header.Get("Content-Type")
	if contentType == "" {
		// C2: the deferred automatic value resolves at the request level,
		// between the explicit header and the client default.
		contentType = r.autoContentType
	}
	if contentType == "" {
		contentType = c.headers.Get("Content-Type")
	}
	if contentType == "" {
		contentType = defaultBodyContentType
		// Write-back of the resolved default (T-139, see GoDoc). The header
		// map is lazily initialized on first use (12-perf §2.1); this runs
		// at most once per request — on the first attempt only.
		if r.header == nil {
			r.header = make(http.Header, 4)
		}
		r.header.Set("Content-Type", contentType)
	}

	enc, cerr := lookupEncoder(c.encoders, contentType)
	if cerr != nil {
		return cerr
	}

	var buf bytes.Buffer
	buf.Grow(encodeBufferInitialSize)
	// HK-008 recover guard (hook spec §4.3.3 HK-008 row, §4.3.5, §5.1.2
	// step 6): the codec call runs in the dedicated safeCallEncoder frame,
	// which converts both a returned error and a recovered panic into
	// *CodecError. On panic the request MUST NOT be sent — the error return
	// short-circuits the attempt before the build stage.
	if encErr := c.safeCallEncoder(ctx, r, enc, contentType, &buf, r.body); encErr != nil {
		return encErr
	}

	r.bodyBytes = buf.Bytes()
	r.body = nil
	return nil
}

// safeCallEncoder invokes one HK-008 encoder behind the engine recover
// guard (hook spec §4.3.3 HK-008 row, §4.3.5). Layered-frame pattern
// mirroring the hook_engine.go safeCallXxx family: the codec runs in this
// dedicated frame so the normal path pays a single open-coded defer and
// allocates nothing (G-08, 12-perf §4.4), while a panicking encoder is
// recovered here instead of propagating to the caller (T-128).
//
// A recovered panic fires HK-006 with the raw recover() value first, then
// surfaces as *CodecError{Op:"encode", Panicked:true} with the panic value
// wrapped in Err (§4.3.5) — the engine MUST NOT send the request afterwards
// and MUST NOT fall back to another encoder (C3: silent degradation would
// put wrong wire data on the wire). A plain codec error keeps the existing
// *CodecError{Panicked:false} wrap; both wraps and the fmt.Errorf are
// cold-path constructions.
func (c *Client) safeCallEncoder(ctx context.Context, req *Request, enc Encoder, contentType string, w io.Writer, v any) (err error) {
	defer func() {
		if p := recover(); p != nil {
			c.notifyPanic(ctx, req, p)
			key, _ := codecKey(contentType)
			err = &CodecError{Op: "encode", ContentType: key, Panicked: true, Err: fmt.Errorf("panic: %v", p)}
		}
	}()
	if encErr := enc.Encode(w, v); encErr != nil {
		// Wrap the raw codec error as *CodecError (HK-008 failure); the
		// lookup succeeded, so the normalized key is available.
		key, _ := codecKey(contentType)
		return &CodecError{Op: "encode", ContentType: key, Err: encErr}
	}
	return nil
}

// closePendingRequestBody releases the request-side body resource when an
// attempt short-circuits BEFORE the *http.Request was built (HK-001 error or
// panic, re-encode failure): encoded bytes need no cleanup, and a streaming
// body is closed when it is an io.Closer — the same ownership the engine
// exercises through httpReq.Body.Close() on the post-build short-circuit
// paths (hook spec §5.4.3 "短路未发送", T-61/T-63).
func closePendingRequestBody(r *Request) {
	if r.isBodyStream {
		if rc, ok := r.bodyStream.(io.Closer); ok {
			_ = rc.Close()
		}
	}
}

// bufferResponseBody reads raw.Body into memory (12-perf §3.1); see
// bufferResponseBodyTruncated for the full semantics. This two-result form
// discards the truncation report and is retained for the unit-level
// buffering tests (middleware_test.go); the engine calls the three-result
// variant to wire resp.Truncated() (hook spec §5.3, T-101).
func bufferResponseBody(raw *http.Response, limit int64) ([]byte, error) {
	body, _, err := bufferResponseBodyTruncated(raw, limit)
	return body, err
}

// bufferResponseBodyTruncated reads raw.Body into memory (12-perf §3.1). The
// buffer is preallocated from Content-Length when known, capped at
// maxResponseBodyPrealloc (12-perf §6.2 rule 9). When limit > 0 the read is
// truncated to limit bytes via io.LimitReader (T-101); the unread remainder
// is handled by the single drainAndClose defer at the call site. truncated
// reports exactly whether the source carried more than limit bytes (hook
// spec §5.3 "超限截断并置 resp.Truncated() == true"): one probe byte beyond
// the limit is read so a lying Content-Length can neither hide nor fake the
// truncation.
//
// A known-empty body (ContentLength == 0) skips buffering entirely and reads
// as nil, keeping the zero-length response path allocation-free.
func bufferResponseBodyTruncated(raw *http.Response, limit int64) ([]byte, bool, error) {
	if raw.ContentLength == 0 {
		return nil, false, nil
	}
	var src io.Reader = raw.Body
	size := raw.ContentLength // -1 = unknown (e.g. chunked)
	if limit > 0 {
		// Probe one byte past the limit for the truncation report; a
		// MaxInt64 limit overflows the probe and can never truncate, so it
		// reads with the plain limit instead.
		probe := limit + 1
		if probe <= 0 {
			probe = limit
		}
		src = io.LimitReader(raw.Body, probe)
		if size < 0 || size > limit {
			size = limit
		}
	}
	var buf bytes.Buffer
	if size > 0 {
		if size > maxResponseBodyPrealloc {
			size = maxResponseBodyPrealloc
		}
		// O2 (batch D perf): Grow covers the payload PLUS bytes.MinRead so
		// ReadFrom's internal grow(MinRead) always succeeds by reslicing —
		// one allocation instead of the historical small-buffer + growSlice
		// regrowth (same preallocation shape as stdlib io.ReadAll). size is
		// already capped by limit/maxResponseBodyPrealloc, so the +MinRead
		// stays within 1 MiB + 512 B even for a hostile Content-Length; the
		// int conversion remains 32-bit safe.
		buf.Grow(int(size) + bytes.MinRead)
	} else {
		// Unknown length (ContentLength < 0 with no limit): preseed the
		// ReadFrom minimum so the first internal grow reslices instead of
		// allocating (still a single allocation, mirroring io.ReadAll's
		// 512-byte start).
		buf.Grow(bytes.MinRead)
	}
	if _, err := buf.ReadFrom(src); err != nil {
		return nil, false, err
	}
	body := buf.Bytes()
	if limit > 0 && int64(len(body)) > limit {
		body = body[:limit]
		return body, true, nil
	}
	return body, false, nil
}

// decodeBody routes the buffered response body through the Decoder
// registered for contentType (HK-009, C-02 lookup). A registry miss or a
// codec failure short-circuits as *CodecError carrying the raw error
// (C4: decoding is never skipped silently). Decoding operates exclusively
// on the buffer — the raw body lifecycle belongs to the engine's single
// cleanup defer (codec.go preconditions).
//
// This three-argument form carries no recover guard and no HK-006 context;
// the request pipeline MUST go through safeDecodeBody instead (hook spec
// §4.3.5, T-129). This form stays available for direct unit-level coverage
// of the lookup/decode-error semantics (middleware_test.go).
func (c *Client) decodeBody(contentType string, body []byte, v any) error {
	dec, cerr := lookupDecoder(c.decoders, contentType)
	if cerr != nil {
		return cerr
	}
	// O6: prefer the optional []byte fast path when the looked-up Decoder
	// implements bytesDecoder (the built-in jsonDecoder does) — it passes the
	// buffer straight to json.Unmarshal, skipping the bytes.Reader +
	// json.Decoder + internal read buffer that the Reader path allocates. A
	// third-party Decoder without DecodeBytes falls back to the unchanged
	// Reader wrap, so custom codecs are completely unaffected.
	var decErr error
	if bd, ok := dec.(bytesDecoder); ok {
		decErr = bd.DecodeBytes(body, v)
	} else {
		decErr = dec.Decode(bytes.NewReader(body), v)
	}
	if decErr != nil {
		key, _ := codecKey(contentType)
		return &CodecError{Op: "decode", ContentType: key, Err: decErr}
	}
	return nil
}

// safeDecodeBody routes the buffered body through decodeBody behind the
// engine recover guard (hook spec §4.3.3 HK-009 row, §4.3.5, §5.1.2 step
// 14b). Layered-frame pattern mirroring the hook_engine.go safeCallXxx
// family: the normal path pays a single open-coded defer and allocates
// nothing (G-08). decodeBody's only panic sources are the codec calls —
// bd.DecodeBytes (O6 fast path) or dec.Decode (Reader fallback);
// lookupDecoder, codecKey and bytes.NewReader are panic-free — so guarding
// this frame is equivalent to guarding the codec call itself, while
// decodeBody's unit-tested three-argument signature stays intact.
//
// A recovered panic fires HK-006 with the raw recover() value first, then
// surfaces as *CodecError{Op:"decode", Panicked:true} with the panic value
// wrapped in Err; the caller's existing decode-error flow then feeds HK-011
// (result=nil, err) and HK-003 on the final failure — exactly the §5.1.2
// step 14b order (T-129). The body lifecycle is untouched: the engine's
// single cleanup defer, registered in an outer frame, closes it exactly
// once and releases the connection.
func (c *Client) safeDecodeBody(ctx context.Context, req *Request, contentType string, body []byte, v any) (err error) {
	defer func() {
		if p := recover(); p != nil {
			c.notifyPanic(ctx, req, p)
			key, _ := codecKey(contentType)
			err = &CodecError{Op: "decode", ContentType: key, Panicked: true, Err: fmt.Errorf("panic: %v", p)}
		}
	}()
	return c.decodeBody(contentType, body, v)
}

// decodeFinalResponse runs the HK-009 decode stage and the HK-011 dispatch
// exactly ONCE on the final response, after the retry loop has exited (hook
// spec §5.1.2 step 14b; P1-2 fix). It is the post-loop relocation of the
// former per-attempt decode stage: moving it out of runAttempt is what makes
// HK-011 fire once per logical request (§4.1.1 HK-011 idempotency "重试轮次内
// 不触发——解码仅在退出重试循环后执行") and keeps HK-004 (evaluated inside the
// loop) observing an UNDECODED response (§4.2.3 HK-004 row: Result()/Error()
// read nil there — the resp.decoded gate of D-32 stays unset until here).
//
// Decoding runs only when a decode target is bound (11-api §4.2/§4.3); a
// missing decoder or a codec failure surfaces as *CodecError (C4: a registry
// miss is never skipped silently). The engine skips decoding — without error,
// flagged via resp.decodeSkipped — when no target is bound, when the buffered
// body is empty, or in streaming mode (§4.1.1 HK-009 "未绑定目标"/"空 Body",
// §6.3.5); HK-011 MUST NOT fire on a skipped decode. On failure the slot is
// reset so Result()/Error() read nil (response.go contract, T-75) and the
// *CodecError is recorded on resp.err and returned (the caller then fires
// HK-003, §5.1.2 step 14b failure order: HK-011 → HK-003 → return codecErr).
//
// The body consumed is resp.body, which already reflects any HK-002
// SetBodyOverride (§3.2.2, §4.1.1 HK-002 "SetBodyOverride MUST 影响 HK-009 的
// 解码输入"). ctx is execute's live total context (buffered-mode per-attempt
// contexts are already canceled when the loop returns; a streaming final
// response holds its cancels until RawBody.Close and never decodes), which
// never carried the attempt key — so each decode branch re-injects the FINAL
// attempt value via
// withDecodeAttemptValue before HK-009/HK-011 run, restoring the §4.2.1
// attempt-key contract post-loop (N-1). The injection is D-21-gated and
// decode-branch-only: the zero-hook path and a skipped decode pay no
// allocation (G-08).
func (c *Client) decodeFinalResponse(ctx context.Context, r *Request, resp *Response) error {
	if resp == nil || resp.rawResponse == nil {
		return nil // no response to decode (engine-failure path; err already set)
	}
	raw := resp.rawResponse
	body := resp.body

	var decodeErr error
	var decodeResult any
	decoded := false
	contentType := raw.Header.Get("Content-Type")
	switch {
	case r.doNotParseResponse:
		// Streaming mode never decodes; both slots read nil.
		r.result, r.error_ = nil, nil
		resp.decodeSkipped = true
	case len(body) == 0:
		// Empty body: decoding is skipped (hook spec §4.1.1 HK-009
		// "空 Body … 置 resp.DecodeSkipped = true"); the 2xx slot rule
		// stays authoritative for Error().
		if raw.StatusCode >= 200 && raw.StatusCode <= 299 {
			r.error_ = nil
		}
		resp.decodeSkipped = true
	case raw.StatusCode >= 200 && raw.StatusCode <= 299:
		// Not an error response: Error() reads nil (response.go GoDoc).
		r.error_ = nil
		if r.result != nil {
			decoded = true
			ctx = c.withDecodeAttemptValue(ctx, r) // N-1: §4.2.1 attempt key
			if decodeErr = c.safeDecodeBody(ctx, r, contentType, body, r.result); decodeErr != nil {
				r.result = nil
			} else {
				decodeResult = r.result
				// Slot exposure gate (M2-16-BUG-1/D-32): the decode stage
				// completed successfully, so Result()/Error() may now read
				// the bound target. Set before HK-011 fires so the
				// OnAfterDecode hooks observe the filled slots (11-api
				// §4.6 HK-011). A failed decode leaves it unset and the
				// slot nil'd above (T-75: partial data never exposed).
				resp.decoded = true
			}
		} else {
			resp.decodeSkipped = true // unbound target (hook spec §6.3.5)
		}
	default:
		// Not a success response: Result() reads nil — mirrors the 2xx
		// branch's r.error_ = nil (11-api §4.3 slot rule; batch-C C1). Without
		// this reset a dual-slot binding leaked the never-decoded SetResult
		// pointer through the resp.decoded gate the error-slot decode opens.
		r.result = nil
		if r.error_ != nil {
			decoded = true
			ctx = c.withDecodeAttemptValue(ctx, r) // N-1: §4.2.1 attempt key
			if decodeErr = c.safeDecodeBody(ctx, r, contentType, body, r.error_); decodeErr != nil {
				r.error_ = nil
			} else {
				decodeResult = r.error_
				resp.decoded = true // see the 2xx branch (M2-16-BUG-1/D-32)
			}
		} else {
			resp.decodeSkipped = true // unbound target (hook spec §6.3.5)
		}
	}

	// HK-011 OnAfterDecode: reverse order by default, five-parameter void
	// event (hook spec appendix B.16) — fired only when a decode actually ran;
	// a skipped decode (resp.DecodeSkipped) MUST NOT trigger it. Success passes
	// the decoded target with a nil error; failure passes nil with the
	// *CodecError (hook.go AfterDecodeHook contract).
	if decoded {
		c.dispatchAfterDecodeHooks(ctx, r, resp, decodeResult, decodeErr)
	}

	if decodeErr != nil {
		// Record the engine-level error on the Response (response.go contract:
		// err carries codec/transport failures, never HTTP status errors). The
		// cleanup defer already owns the body; HK-003 fires on the final
		// failure exit of execute (§5.1.2 step 14b: HK-011 → HK-003 → return).
		resp.err = decodeErr
		return decodeErr
	}
	return nil
}

// withDecodeAttemptValue restores the §4.2.1 attempt-key contract for the
// post-loop decode stage (N-1): decodeFinalResponse runs on execute's total
// context — the per-attempt contexts that carried ctxKeyAttempt are canceled
// when the retry loop returns — so without this re-injection HK-009/HK-011
// would read AttemptFromContext(ctx) == 0 (spec-review N-1: §4.2.1 lists the
// attempt key as a MUST for every hook ctx). The FINAL attempt value
// (r.attempt, 1-based, authoritative after the loop) is layered on under the
// exact D-21 gate of newAttemptContext (retry.go): contextValuesEnabled for
// the client-level consumers ORed with hasAnyHook(c, r) so a request carrying
// exclusively request-level hooks still observes the value (M2-08 KF-3).
// Callers invoke it only on the decode branches, so the zero-hook,
// zero-configuration path and every skipped decode stay allocation-free
// (G-08: the B1/B3/B5 budgets are untouched).
func (c *Client) withDecodeAttemptValue(ctx context.Context, r *Request) context.Context {
	if contextValuesEnabled(c) || hasAnyHook(c, r) {
		return context.WithValue(ctx, ctxKeyAttempt, r.attempt)
	}
	return ctx
}

// === M3-05 observability helpers (13-obs §2/§3/§5) ===
//
// All helpers below run exclusively behind an observer gate — the metrics
// nil check, the logger sink/Enabled checks or the debug flags — so the
// default hot path never reaches them (12-perf §1.2, G-08). Rendering is
// cold-path work: fmt/strings/slices are allowed here (roadmap §9.1 rule 1:
// error construction, panic recovery, V(>=2) logging and debug mode are the
// sanctioned cold-path exemptions).

// debugBodySummaryLimit caps the response body bytes rendered in the V(1)
// debug summary (13-obs §2.5: the digest is the "前 512 字节"; full bodies
// MUST NOT reach the log).
const debugBodySummaryLimit = 512

// metricsHostFor derives the low-cardinality host label of a request for
// metrics and logs (13-obs §2.3 host = URL.Host; §3.4: full URLs, paths and
// query parameters MUST NOT be label values). It re-resolves the target URL
// deterministically from the same inputs the build stage uses, so every
// recording site of one logical request — the entry/exit gauge pair,
// RecordRequest and RecordRetry — reports an identical label set even before
// the first attempt built a wire request. Hook rewrites of the wire URL
// (allowHostOverride) never leak into the labels, keeping cardinality
// bounded by the configured targets. Unparsable targets degrade to "".
func metricsHostFor(r *Request) string {
	u, err := url.Parse(r.resolveURL(r.url))
	if err != nil {
		return ""
	}
	return u.Host
}

// finalRequestURL reports the full URL for the url field of the log lines
// (13-obs §2.3): the wire URL of the built native request when an attempt
// reached the build stage, otherwise the resolved target URL (early failures
// — encode, HK-001 short-circuit, build errors — never build a wire request).
// Userinfo credentials are masked on BOTH arms (redactedURLString, 13-obs
// §2.5; batch-C C5) so a "http://user:pass@host" base URL never reaches the
// log; a userinfo-free URL renders byte-identical.
func finalRequestURL(r *Request) string {
	if rr := r.rawRequest; rr != nil && rr.URL != nil {
		return redactedURLString(rr.URL)
	}
	resolved := r.resolveURL(r.url)
	if u, err := url.Parse(resolved); err == nil && u.User != nil {
		return redactedURLString(u)
	}
	return resolved
}

// renderDebugResponse renders the debug-mode response summary as a single
// V(1) text artifact (13-obs §5.3 response row: status_code, headers, body
// digest). Headers are emitted in sorted-key order for deterministic output
// and pass through redactHeader so sensitive values (Set-Cookie and friends,
// §2.5) never reach the log; the body digest is capped at
// debugBodySummaryLimit bytes with the truncation marker of §5.1 style. body
// is nil in streaming mode — the dump then shows the status line and headers
// only. The rendered artifact travels as the log MESSAGE (the §2.3 whitelist
// has no key for multi-line dumps; messages of structured event lines stay
// literal constants — see the debug block in runAttempt).
func renderDebugResponse(raw *http.Response, body []byte) string {
	var b strings.Builder
	b.WriteString(raw.Proto)
	b.WriteByte(' ')
	b.WriteString(raw.Status)
	b.WriteByte('\n')

	keys := make([]string, 0, len(raw.Header))
	for k := range raw.Header {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		for _, v := range raw.Header[k] {
			b.WriteString(k)
			b.WriteString(": ")
			b.WriteString(redactHeader(k, v))
			b.WriteByte('\n')
		}
	}

	if len(body) > 0 {
		b.WriteByte('\n')
		summary := body
		if len(summary) > debugBodySummaryLimit {
			summary = summary[:debugBodySummaryLimit]
		}
		b.Write(summary)
		if len(body) > debugBodySummaryLimit {
			b.WriteString("\n... (truncated, total " + strconv.Itoa(len(body)) + " bytes)")
		}
	}
	return b.String()
}

// renderTraceInfo renders the full TraceInfo breakdown as a V(1) text
// artifact (13-obs §5.3 TraceInfo row: "全部耗时字段" when EnableTraceInfo
// joins debug mode). Every field of the value snapshot is emitted, including
// the connection metadata; RemoteAddr is skipped when nil (no connection was
// ever obtained). Like renderDebugResponse the artifact travels as the log
// message — the §2.3 whitelist has no per-phase duration keys.
func renderTraceInfo(ti TraceInfo) string {
	var b strings.Builder
	b.WriteString("trace total=")
	b.WriteString(ti.Total.String())
	b.WriteString(" dns=")
	b.WriteString(ti.DNSLookup.String())
	b.WriteString(" tcp=")
	b.WriteString(ti.TCPConnect.String())
	b.WriteString(" tls=")
	b.WriteString(ti.TLSHandshake.String())
	b.WriteString(" ttfb=")
	b.WriteString(ti.TTFB.String())
	b.WriteString(" server=")
	b.WriteString(ti.Server.String())
	b.WriteString(" attempt=")
	b.WriteString(strconv.Itoa(ti.Attempt))
	b.WriteString(" reused=")
	b.WriteString(strconv.FormatBool(ti.Reused))
	b.WriteString(" was_idle=")
	b.WriteString(strconv.FormatBool(ti.WasIdle))
	b.WriteString(" idle_time=")
	b.WriteString(ti.IdleTime.String())
	if ti.RemoteAddr != nil {
		b.WriteString(" remote_addr=")
		b.WriteString(ti.RemoteAddr.String())
	}
	return b.String()
}
