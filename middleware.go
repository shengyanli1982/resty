package resty

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
)

// This file is the request orchestration engine (10-arch §7 data flow):
// encode → build *http.Request → HK-001 → HK-010 → RoundTrip → buffer body
// with a single deferred close → HK-002 → decode → HK-011, wrapped by the
// retry loop (retry.go executeWithRetry, which owns the attempt counter,
// the per-attempt contexts, the HK-004 decision and the HK-005 notification)
// on top of the frozen transport decoration chain (client_transport.go
// Build). The step order is a design invariant (roadmap §9.13: encode
// (HK-008) → HK-001 → HK-010 → RoundTrip → HK-002 → decode (HK-009) →
// HK-011 → HK-004 → [HK-005]) and MUST NOT be rearranged. Observability
// (M3-05) joins at the remaining M3 anchors below.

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

	// M3: metrics/log here (RecordRequest, IncrementActiveRequests and the
	// request-level log line; 13-obs §2.2, 15-eco §3.1).

	// === URL resolution: {path} params → base URL join → query append ===
	finalURL := r.resolveURL(url)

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
	defer cancelTotal()

	// runAttempt is the complete single-attempt pipeline (10-arch §7). The
	// step order is the roadmap §9.13 invariant — encode(HK-008) → HK-001 →
	// HK-010 → RoundTrip → HK-002 → decode(HK-009) → HK-011 — plus the
	// errorOnNon2xx decision; every attempt re-runs it in full (15-eco §2.4
	// invariant 1: auth refresh / signature recompute rely on this). The
	// loop passes the fresh per-attempt context in; runAttempt MUST NOT
	// layer timeouts, evaluate HK-004 or fire HK-005 itself (retry.go
	// contract).
	runAttempt := func(ctx context.Context) (*Response, error) {
		// === Encoding stage (HK-008): r.body → r.bodyBytes ===
		if err := r.encodeBody(); err != nil {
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

		// === Build *http.Request ===
		var bodyReader io.Reader
		switch {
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
		httpReq, err := http.NewRequestWithContext(ctx, method, finalURL, bodyReader)
		if err != nil {
			return newResponse(r, nil, nil, time.Time{}, err), err
		}

		// Headers: request-level values first, client-level defaults fill the
		// gaps (dst-wins merge, T-97); values are copied, never aliased.
		mergeHeaders(httpReq.Header, r.header)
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
		// SetAllowHostOverride(false) — the default — the engine re-checks
		// after HK-001/HK-010 all ran and before RoundTrip that the final
		// host did not deviate from the original target. The baseline is
		// captured here, before any hook sees the request. The gate requires
		// a registered hook (hasAnyHook): with zero hooks nothing can
		// rewrite the URL, so the zero-hook hot path skips the check
		// entirely (G-08, 12-perf §5.1). When SetAllowHostOverride(true)
		// the re-check is skipped and hook rewrites are honored (§7.1).
		recheckHost := !c.allowHostOverride && hasAnyHook(c, r)
		var originalHost string
		if recheckHost {
			originalHost = httpReq.URL.Host
		}

		// === HK-001 OnBeforeRequest: client-level then request-level in
		// registration order; an error short-circuits wrapped as *HookError
		// (hook_engine.go) and aborts the attempt (hook spec §5.1.2 step 7:
		// the built request body is closed before the failure surfaces).
		if err := c.dispatchRequestHooks(ctx, r); err != nil {
			if httpReq.Body != nil {
				_ = httpReq.Body.Close()
			}
			return newResponse(r, nil, nil, time.Time{}, err), err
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

		// === RoundTrip ===
		// Dispatch always goes through httpClient.Do so that redirect and
		// cookie-jar semantics apply (10-arch §7: transport layer →
		// http.Client.Do) on top of the HK-007 chain frozen by Build.
		rawResp, err := c.httpClient.Do(httpReq)
		// receivedAt is stamped when the round trip returns, so body buffering
		// time is not counted (response.go newResponse contract).
		receivedAt := time.Now().UTC()
		if err != nil {
			// Engine-level failure: no usable response (contract C-01). net/http
			// guarantees any body on this path is already closed, so no cleanup
			// is required here. HK-003 fires once on the final failure exit of
			// execute, not per attempt (hook spec §5.4.1).
			return newResponse(r, nil, nil, time.Time{}, err), err
		}

		// Single cleanup point (12-perf §3.1, contract C-08): registered
		// immediately after the response is obtained and covering every
		// subsequent exit path of this attempt. Streaming mode
		// (SetDoNotParseResponse) transfers close responsibility to the
		// caller via RawBody and MUST NOT close here (04-conv F08, roadmap
		// §9.9); on a retry the loop performs the only drain instead.
		if !r.doNotParseResponse {
			// M3: metrics/log here (DecrementActiveRequests joins this cleanup
			// defer — 12-perf §3.1).
			defer drainAndClose(rawResp.Body)
		}

		// === Body buffering ===
		var body []byte
		if !r.doNotParseResponse {
			body, err = bufferResponseBody(rawResp, c.responseBodyLimit)
			if err != nil {
				return newResponse(r, rawResp, nil, receivedAt, err), err
			}
		}

		// The Response is constructed before HK-002 so the hooks observe the
		// buffered body (hook spec §5.1.2 step 11); its err slot is still
		// nil — the decode outcome travels via HK-011's arguments and, on
		// failure, is recorded on the Response below before it is returned.
		resp := newResponse(r, rawResp, body, receivedAt, nil)

		// === HK-002 OnAfterResponse: reverse order by default
		// (SetReverseResponseHooks(false) switches to registration order);
		// an error short-circuits after the cleanup defer is in place, so
		// the body is closed when this attempt frame returns and HK-003
		// (fired by execute on the final error) observes a cleaned-up
		// response (12-perf §3.1, T-05).
		if err := c.dispatchResponseHooks(ctx, r, resp); err != nil {
			return resp, err
		}

		// === Decoding stage (HK-009) ===
		// Decoding runs only when a decode target is set (11-api §4.2/§4.3);
		// a missing decoder or a codec failure short-circuits as *CodecError —
		// decoding is never skipped silently (C4). On failure the engine resets
		// the slot so Result()/Error() read nil (response.go GoDoc contract).
		var decodeErr error
		var decodeResult any
		decoded := false
		contentType := rawResp.Header.Get("Content-Type")
		switch {
		case r.doNotParseResponse:
			// Streaming mode never decodes; both slots read nil.
			r.result, r.error_ = nil, nil
		case rawResp.StatusCode >= 200 && rawResp.StatusCode <= 299:
			// Not an error response: Error() reads nil (response.go GoDoc).
			r.error_ = nil
			if r.result != nil {
				decoded = true
				if decodeErr = c.decodeBody(contentType, body, r.result); decodeErr != nil {
					r.result = nil
				} else {
					decodeResult = r.result
				}
			}
		default:
			if r.error_ != nil {
				decoded = true
				if decodeErr = c.decodeBody(contentType, body, r.error_); decodeErr != nil {
					r.error_ = nil
				} else {
					decodeResult = r.error_
				}
			}
		}

		// === HK-011 OnAfterDecode: reverse order by default, five-parameter
		// void event (hook spec appendix B.16) — fired only when a decode
		// actually ran; a skipped decode (no target bound, streaming mode)
		// MUST NOT trigger it. Success passes the decoded target with a nil
		// error; failure passes nil with the *CodecError (hook.go
		// AfterDecodeHook contract).
		if decoded {
			c.dispatchAfterDecodeHooks(ctx, r, resp, decodeResult, decodeErr)
		}

		if decodeErr != nil {
			// Record the engine-level error on the Response (response.go
			// contract: err carries codec/transport failures, never HTTP
			// status errors). The cleanup defer already owns the body;
			// HK-003 fires on the final failure exit of execute.
			resp.err = decodeErr
			return resp, decodeErr
		}

		// SetErrorOnNon2xx (T-98): a non-2xx status becomes an error return.
		// The Response stays authoritative for the status itself (IsError); the
		// error is not stored in Response.err (HTTP status errors are excluded
		// there by the response.go contract). HK-003 fires only when this
		// error survives the loop as the final result; HK-004 (loop-owned)
		// may still retry this response.
		if c.errorOnNon2xx && (rawResp.StatusCode < 200 || rawResp.StatusCode > 299) {
			statusErr := errors.New("resty: unexpected response status: " + rawResp.Status)
			return resp, statusErr
		}

		return resp, nil
	}

	// === Retry loop (retry.go executeWithRetry): HK-004 decides, HK-005
	// notifies, ErrRetryExhausted/ErrBodyStreamNoRetry sentinels and the
	// backoff waits are all loop-owned (10-arch §4.8). ===
	resp, err := c.executeWithRetry(ctx, r, runAttempt)
	if err != nil {
		// === HK-003 OnError: exactly once, on the final failure exit ===
		// The error is already final and wrapped (11-api §7.4 rule 4 — e.g.
		// *HookError, *CodecError or the ErrRetryExhausted wrap), and every
		// per-attempt cleanup defer has already run (12-perf §3.1: cleanup
		// precedes notification). No ctx check: cancellation itself is an
		// HK-003 trigger (hook spec §4.1.1, T-35). Success — including a
		// streaming success whose body the caller owns — never fires it.
		c.notifyError(ctx, r, resp, err)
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
// the UTC start time are always injected; the client name and the engine
// logger keep their per-value zero-cost omissions (the getters report the
// same results when the keys are absent).
//
// Value types are fixed by the context.go contract: string / time.Time (UTC)
// / string / logr.Logger (injected via logr.NewContext so third-party code
// reading logr.FromContext observes the same logger).
func injectRequestValues(ctx context.Context, c *Client, r ...*Request) context.Context {
	var req *Request
	if len(r) > 0 {
		req = r[0]
	}
	if !contextValuesEnabled(c) && !hasAnyHook(c, req) {
		return ctx
	}
	ctx = context.WithValue(ctx, ctxKeyRequestID, nextRequestID())
	ctx = context.WithValue(ctx, ctxKeyStartedAt, time.Now().UTC())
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
// u already carries a query. With no parameters u is returned unchanged and
// without allocating (B1 budget).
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
	if strings.Contains(u, "?") {
		return u + "&" + encoded
	}
	return u + "?" + encoded
}

// encodeBody routes a pending r.body value through the Encoder registered
// for the effective request Content-Type (HK-008, encoding stage of 10-arch
// §7) and stores the result in r.bodyBytes, restoring the exclusive body
// representation invariant (request.go: exactly one of body / bodyBytes /
// bodyStream is populated; retry replays then reuse the encoded bytes
// without re-allocating, T-145). A body already in its final representation
// (pass-through bytes, stream, or none) skips the stage entirely.
//
// The effective Content-Type resolves request header → client default →
// JSON (T-103); lookup normalization is the registry's job (C-02). A
// registry miss or a codec failure short-circuits as *CodecError with the
// raw error in Err (C3: never fall back silently; error_codec.go GoDoc).
//
// When the resolution falls through to the JSON default, the resolved value
// is written back onto r.header: encoding runs to completion only on the
// first attempt — later attempts replay r.bodyBytes and skip this stage —
// so a Content-Type applied per attempt at build time would be lost on
// retries. Persisting it here keeps every attempt's wire request
// byte-identical, headers included (T-139). Raw pass-through bodies
// ([]byte/string/form) never reach this stage and therefore never get an
// automatic Content-Type (T-104/T-105).
func (r *Request) encodeBody() error {
	if r.body == nil {
		return nil
	}
	c := r.client

	contentType := r.header.Get("Content-Type")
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
	if encErr := enc.Encode(&buf, r.body); encErr != nil {
		// Wrap the raw codec error as *CodecError (HK-008 failure); the
		// lookup succeeded, so the normalized key is available.
		key, _ := codecKey(contentType)
		return &CodecError{Op: "encode", ContentType: key, Err: encErr}
	}

	r.bodyBytes = buf.Bytes()
	r.body = nil
	return nil
}

// bufferResponseBody reads raw.Body into memory (12-perf §3.1). The buffer
// is preallocated from Content-Length when known, capped at
// maxResponseBodyPrealloc (12-perf §6.2 rule 9). When limit > 0 the read is
// truncated to limit bytes via io.LimitReader (T-101); the unread remainder
// is handled by the single drainAndClose defer at the call site.
//
// A known-empty body (ContentLength == 0) skips buffering entirely and reads
// as nil, keeping the zero-length response path allocation-free.
func bufferResponseBody(raw *http.Response, limit int64) ([]byte, error) {
	if raw.ContentLength == 0 {
		return nil, nil
	}
	var src io.Reader = raw.Body
	size := raw.ContentLength // -1 = unknown (e.g. chunked)
	if limit > 0 {
		src = io.LimitReader(raw.Body, limit)
		if size < 0 || size > limit {
			size = limit
		}
	}
	var buf bytes.Buffer
	if size > 0 {
		if size > maxResponseBodyPrealloc {
			size = maxResponseBodyPrealloc
		}
		buf.Grow(int(size)) // size <= 1 MiB: the int conversion is 32-bit safe
	}
	if _, err := buf.ReadFrom(src); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// decodeBody routes the buffered response body through the Decoder
// registered for contentType (HK-009, C-02 lookup). A registry miss or a
// codec failure short-circuits as *CodecError carrying the raw error
// (C4: decoding is never skipped silently). Decoding operates exclusively
// on the buffer — the raw body lifecycle belongs to the engine's single
// cleanup defer (codec.go preconditions).
func (c *Client) decodeBody(contentType string, body []byte, v any) error {
	dec, cerr := lookupDecoder(c.decoders, contentType)
	if cerr != nil {
		return cerr
	}
	if decErr := dec.Decode(bytes.NewReader(body), v); decErr != nil {
		key, _ := codecKey(contentType)
		return &CodecError{Op: "decode", ContentType: key, Err: decErr}
	}
	return nil
}
