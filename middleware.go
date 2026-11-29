package resty

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
)

// This file is the request orchestration engine (10-arch §7 data flow, M1
// scope): encode → build *http.Request → RoundTrip → buffer body with a
// single deferred close → decode. Hook dispatch (M2-08), the retry loop
// (M2-07), the transport decoration chain (M2-06) and observability
// (M3-05) join at the anchored positions below; the step order is a design
// invariant (roadmap §9.13) and MUST NOT be rearranged when they arrive.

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
// Return contract:
//   - Engine-level failures (closed client, URL/build errors, body limit,
//     codec failures, transport errors) return a non-nil error alongside a
//     *Response built via newResponse; before a response is received the
//     raw response and body are nil, and all Response getters safely report
//     zero values (A2).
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

	r.method = method
	r.url = url

	// M3: metrics/log here (RecordRequest, IncrementActiveRequests and the
	// request-level log line; 13-obs §2.2, 15-eco §3.1).

	// === URL resolution: {path} params → base URL join → query append ===
	finalURL := r.resolveURL(url)

	// === Context: injected values (11-api §8.1/§8.2, conditional per D-21),
	// then timeout layers nested outermost-first (11-api §8.4) ===
	ctx := r.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = injectRequestValues(ctx, c)

	ctx, cancelTotal := withTotalTimeout(ctx, c)
	defer cancelTotal()

	// M2: retry loop wraps here — every attempt from this point builds a
	// fresh child context, drains the previous response body and waits the
	// backoff under withRetryTimeout before re-entering (M2-07/M2-08,
	// 11-api §8.3, 12-perf §3.2/§3.3).
	r.attempt = 1
	if contextValuesEnabled(c) {
		// D-21: the attempt context value shares the injection gate with
		// injectRequestValues; the r.attempt field itself is maintained
		// unconditionally (the retry engine reads the field, not the ctx).
		ctx = context.WithValue(ctx, ctxKeyAttempt, r.attempt)
	}

	ctx, cancelAttempt := withAttemptTimeout(ctx, c, r)
	defer cancelAttempt()

	// === Encoding stage (HK-008): r.body → r.bodyBytes ===
	encoded, err := r.encodeBody()
	if err != nil {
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
		// §3.2). Non-replayable: the retry short-circuit is wired in M2-07.
		bodyReader = r.bodyStream
	case r.bodyBytes != nil:
		// *bytes.Reader gives net/http the exact ContentLength and a GetBody
		// snapshot for free, making the body replayable across retries
		// (T-139/T-140, 12-perf §7.2) without retaining an extra copy.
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

	// An encoded body whose Content-Type was resolved from the JSON default
	// declares it on the wire as well (T-103). Raw pass-through bodies
	// ([]byte/string/form) never get an automatic Content-Type (T-104/T-105).
	if encoded && httpReq.Header.Get("Content-Type") == "" {
		httpReq.Header.Set("Content-Type", defaultBodyContentType)
	}

	// The native request is exposed to HK-010 hooks (M2) via this field.
	r.rawRequest = httpReq

	// M2: dispatchRequestHooks here (HK-001 OnBeforeRequest: client-level
	// then request-level in registration order; an error short-circuits and
	// is wrapped as *HookError — M2-03).
	// M2: dispatchRawRequestHooks here (HK-010 OnRequestBuilt, registration
	// order; on short-circuit the engine MUST also close httpReq.Body —
	// 12-perf §3.1 exit-path table).

	// === RoundTrip ===
	// Dispatch always goes through httpClient.Do so that redirect and
	// cookie-jar semantics apply (10-arch §7: transport layer → http.Client.Do).
	// M2-06: the decorated chain from buildTransport is installed into
	// httpClient.Transport by Build() at that point; this call site stays.
	rawResp, err := c.httpClient.Do(httpReq)
	// receivedAt is stamped when the round trip returns, so body buffering
	// time is not counted (response.go newResponse contract).
	receivedAt := time.Now().UTC()
	if err != nil {
		// Engine-level failure: no usable response (contract C-01). net/http
		// guarantees any body on this path is already closed, so no cleanup
		// is required here.
		// M2: dispatch OnError hooks here (HK-003; cleanup precedes
		// notification — 12-perf §3.1).
		return newResponse(r, nil, nil, time.Time{}, err), err
	}

	// Single cleanup point (12-perf §3.1, contract C-08): registered
	// immediately after the response is obtained and covering every
	// subsequent exit path. Streaming mode (SetDoNotParseResponse) transfers
	// close responsibility to the caller via RawBody and MUST NOT close here
	// (04-conv F08, roadmap §9.9).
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

	// M2: dispatchResponseHooks here (HK-002 OnAfterResponse: reverse order
	// by default, SetReverseResponseHooks(false) switches to registration
	// order; an error short-circuits after the cleanup defer is in place).

	// === Decoding stage (HK-009) ===
	// Decoding runs only when a decode target is set (11-api §4.2/§4.3);
	// a missing decoder or a codec failure short-circuits as *CodecError —
	// decoding is never skipped silently (C4). On failure the engine resets
	// the slot so Result()/Error() read nil (response.go GoDoc contract).
	var decodeErr error
	contentType := rawResp.Header.Get("Content-Type")
	switch {
	case r.doNotParseResponse:
		// Streaming mode never decodes; both slots read nil.
		r.result, r.error_ = nil, nil
	case rawResp.StatusCode >= 200 && rawResp.StatusCode <= 299:
		// Not an error response: Error() reads nil (response.go GoDoc).
		r.error_ = nil
		if r.result != nil {
			if decodeErr = c.decodeBody(contentType, body, r.result); decodeErr != nil {
				r.result = nil
			}
		}
	default:
		if r.error_ != nil {
			if decodeErr = c.decodeBody(contentType, body, r.error_); decodeErr != nil {
				r.error_ = nil
			}
		}
	}

	// M2: dispatchAfterDecodeHooks here (HK-011 OnAfterDecode, reverse order
	// by default; the Response is already frozen for mutation).

	resp := newResponse(r, rawResp, body, receivedAt, decodeErr)
	if decodeErr != nil {
		// M2: dispatch OnError hooks here (HK-003; the cleanup defer already
		// owns the body).
		return resp, decodeErr
	}

	// SetErrorOnNon2xx (T-98): a non-2xx status becomes an error return.
	// The Response stays authoritative for the status itself (IsError); the
	// error is not stored in Response.err (HTTP status errors are excluded
	// there by the response.go contract).
	if c.errorOnNon2xx && (rawResp.StatusCode < 200 || rawResp.StatusCode > 299) {
		statusErr := errors.New("resty: unexpected response status: " + rawResp.Status)
		// M2: dispatch OnError hooks here (HK-003, errorOnNon2xx path;
		// HK-004 retry evaluation may still retry this response).
		return resp, statusErr
	}

	// M2: evaluateRetryConditions here (HK-004; on retry: drain this body,
	// fire HK-005 OnRetry, wait the backoff under withRetryTimeout and
	// re-enter the loop above — 10-arch §4.8).

	return resp, nil
}

// injectRequestValues layers the engine context values onto ctx (11-api
// §8.1/§8.2) — only when they have a potential consumer (decision D-21, see
// contextValuesEnabled). Without one, ctx is returned untouched: the
// exported getters already fall back to ""/zero/Discard when their keys are
// absent (context.go contract), so the gated injection is observationally
// identical while the zero-configuration hot path stays allocation-free
// (12-perf §5.1: zero-hook vs stdlib delta == 0 hard assertion).
//
// When enabled, the logical request ID (shared by all retry attempts) and
// the UTC start time are always injected; the client name and the engine
// logger keep their per-value zero-cost omissions (the getters report the
// same results when the keys are absent).
//
// Value types are fixed by the context.go contract: string / time.Time (UTC)
// / string / logr.Logger (injected via logr.NewContext so third-party code
// reading logr.FromContext observes the same logger).
func injectRequestValues(ctx context.Context, c *Client) context.Context {
	if !contextValuesEnabled(c) {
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
// logger, or debug mode. T-161~T-164 observe the getters from hooks or with
// an explicit SetName, both of which satisfy this gate, so the conditional
// injection preserves the documented semantics.
func contextValuesEnabled(c *Client) bool {
	// M2: extend condition with hook registration check
	return c.name != "" || !c.logger.IsZero() || c.debug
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
// without re-allocating, T-145).
//
// The effective Content-Type resolves request header → client default →
// JSON (T-103); lookup normalization is the registry's job (C-02). A
// registry miss or a codec failure short-circuits as *CodecError with the
// raw error in Err (C3: never fall back silently; error_codec.go GoDoc).
//
// encoded reports whether an encoding step actually ran (false for
// pass-through bytes and streaming bodies); the caller uses it to decide the
// default Content-Type header (T-103/T-104).
func (r *Request) encodeBody() (encoded bool, err error) {
	if r.body == nil {
		return false, nil
	}
	c := r.client

	contentType := r.header.Get("Content-Type")
	if contentType == "" {
		contentType = c.headers.Get("Content-Type")
	}
	if contentType == "" {
		contentType = defaultBodyContentType
	}

	enc, cerr := lookupEncoder(c.encoders, contentType)
	if cerr != nil {
		return false, cerr
	}

	var buf bytes.Buffer
	buf.Grow(encodeBufferInitialSize)
	if encErr := enc.Encode(&buf, r.body); encErr != nil {
		// Wrap the raw codec error as *CodecError (HK-008 failure); the
		// lookup succeeded, so the normalized key is available.
		key, _ := codecKey(contentType)
		return false, &CodecError{Op: "encode", ContentType: key, Err: encErr}
	}

	r.bodyBytes = buf.Bytes()
	r.body = nil
	return true, nil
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
