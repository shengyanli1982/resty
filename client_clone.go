package resty

import (
	"net/http"
	"net/url"
	"slices"
)

// Clone returns a deep copy of the client, intended for deriving
// differently configured children on top of shared defaults (12-perf §6.3
// recommendation 7: high-QPS scenarios clone instead of rebuilding).
//
// Copy semantics (T-94, revised by the P0-1 fix):
//
//   - The clone gets its OWN *http.Client (a shallow copy of the parent's, so
//     Jar/CheckRedirect/Timeout carry over). This is what lets each client's
//     Build freeze its HK-007 decoration chain into its own httpClient without
//     a clone's implicit Build re-decorating — and silently rewriting — the
//     parent's already-frozen chain (the double-wrap + shared-write data race
//     of P0-1). The clone's Transport is reset to the parent's UNDECORATED
//     base, so the clone starts its own chain from the pristine base.
//   - The connection pool still lives on the shared underlying *http.Transport
//     (the undecorated base the clone's Transport points at), so the clone
//     reuses the same pool: T-94's "shared *http.Client" is refined to "shared
//     underlying Transport pool". By default that base is the parent's private
//     http.DefaultTransport clone (P2-11), so parent and clone share ONE
//     isolated pool; when the parent has no explicit base (baseTransport nil)
//     both fall back to http.DefaultTransport and share its pool.
//   - All configuration values, the default headers/query parameters/cookies
//     and the encoder/decoder registries are COPIED: setters, codec
//     registration and (from M2 on) hook registration on the clone never
//     affect the parent, and vice versa.
//   - The lifecycle is fresh: the clone starts open even if the parent was
//     closed, and the open/closed flags stay independent — closing one
//     client never fails the other's requests. The connection pool, however,
//     is NOT independent: it lives on the shared underlying Transport base
//     (T-94 refined, "shared underlying Transport pool"), so either client's
//     Close sweeps that pool's idle connections and thereby releases the
//     other client's idle keep-alive connections too — by design; the
//     survivor transparently re-dials on its next request, and in-flight
//     requests are never interrupted (15-eco §4.1). The clone's
//     buildOnce/built are also fresh (unconsumed), so the clone builds its
//     own chain lazily on its first request.
//
// Clone belongs to the construction phase (A5): call it before issuing
// requests on the clone, never concurrently with in-flight requests on the
// source client.
func (c *Client) Clone() *Client {
	n := &Client{
		baseURL: c.baseURL,
		name:    c.name,
		debug:   c.debug,
		logger:  c.logger,
		// httpClient is built below as the clone's OWN shallow copy (P0-1);
		// it is deliberately not shared with the parent here.

		totalTimeout:   c.totalTimeout,
		requestTimeout: c.requestTimeout,
		retryTimeout:   c.retryTimeout,
		retryCount:     c.retryCount,

		// Retry behavior (M2-01): the backoff function value, the default
		// backoff parameters behind SetRetryWaitTime/SetRetryMaxWaitTime
		// (M2-08 — a later wait-setter call on the clone must recompose
		// from the parent's parameters, not from zeros) and the
		// escape-hatch flag copy by assignment; the HK-004 condition slice
		// is cloned like every registry slice below (T-94).
		backoffFunc:              c.backoffFunc,
		retryWaitTime:            c.retryWaitTime,
		retryMaxWaitTime:         c.retryMaxWaitTime,
		retryConditionExhaustive: c.retryConditionExhaustive,
		retryConditions:          slices.Clone(c.retryConditions),

		// Hook registries and transport wrappers (M2-01). slices.Clone
		// keeps a nil slice nil (lazy-init invariant, G-08) and otherwise
		// copies into a fresh backing array, so hook registration on
		// either client never appends into the other's array (T-94).
		onBeforeRequest:   slices.Clone(c.onBeforeRequest),
		onRequestBuilt:    slices.Clone(c.onRequestBuilt),
		onAfterResponse:   slices.Clone(c.onAfterResponse),
		onError:           slices.Clone(c.onError),
		onRetry:           slices.Clone(c.onRetry),
		onPanic:           slices.Clone(c.onPanic),
		onAfterDecode:     slices.Clone(c.onAfterDecode),
		transportWrappers: slices.Clone(c.transportWrappers),

		// baseTransport is the UNDECORATED chain base (P0-1): the clone
		// inherits the same pristine base pointer, so its own Build wraps the
		// shared base (keeping the connection pool) instead of re-decorating
		// the parent's frozen httpClient.Transport. Ownership is NOT
		// inherited (P2-11): ownsBaseTransport stays false on the clone — the
		// base belongs to the parent (its New created the private
		// DefaultTransport clone), so only the parent's Close sweeps it
		// directly; the clone shares the pool through the same pointer.
		baseTransport: c.baseTransport,

		reverseResponseHooks: c.reverseResponseHooks,
		errorOnNon2xx:        c.errorOnNon2xx,
		requestBodyLimit:     c.requestBodyLimit,
		responseBodyLimit:    c.responseBodyLimit,
		allowHostOverride:    c.allowHostOverride,

		// Observability (M3-04/M3-05, 11-api §2.1 copy-everything
		// semantics): the recorder interface value copies by assignment —
		// the clone reports into the same metrics backend — and the
		// slow-hook threshold carries over so the clone warns exactly like
		// the parent (0 disables the check on both).
		metricsRecorder:   c.metricsRecorder,
		slowHookThreshold: c.slowHookThreshold,

		encoders: make(map[string]Encoder, len(c.encoders)),
		decoders: make(map[string]Decoder, len(c.decoders)),
		// closed intentionally left at its zero value: the clone is open.
	}

	// Own *http.Client (P0-1): a shallow copy of the parent's, so Jar,
	// CheckRedirect and Timeout carry over but the clone's Build freezes its
	// HK-007 chain into its OWN httpClient — never writing through to the
	// parent's (which would double-wrap and race the parent's in-flight
	// requests). Transport is reset to the parent's UNDECORATED base
	// (baseTransport, nil when no base was set explicitly), so the clone's
	// implicit Build starts from the pristine base rather than re-decorating
	// the parent's already-frozen chain. The connection pool lives on the
	// shared *http.Transport that baseTransport points at, so pool sharing is
	// preserved (T-94 "shared underlying Transport pool").
	ownClient := *c.httpClient
	ownClient.Transport = c.baseTransport
	n.httpClient = &ownClient

	// http.Header.Clone is nil-safe and copies the value slices, so later
	// per-client mutations cannot write through (util.go mergeHeaders
	// relies on the same isolation for request-level merging).
	n.headers = c.headers.Clone()

	if c.queryParams != nil {
		n.queryParams = make(url.Values, len(c.queryParams))
		for k, v := range c.queryParams {
			n.queryParams[k] = slices.Clone(v)
		}
	}

	if len(c.cookies) > 0 {
		n.cookies = make([]*http.Cookie, len(c.cookies))
		for i, ck := range c.cookies {
			// net/http provides no Cookie.Clone; a value copy isolates
			// every scalar field. The shared Unparsed slice is read-only
			// parser output and never written through this path.
			copied := *ck
			n.cookies[i] = &copied
		}
	}

	for k, v := range c.encoders {
		n.encoders[k] = v
	}
	for k, v := range c.decoders {
		n.decoders[k] = v
	}
	return n
}
