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
// Copy semantics (T-94):
//
//   - The underlying *http.Client is SHARED, so the clone reuses the same
//     connection pool.
//   - All configuration values, the default headers/query parameters/cookies
//     and the encoder/decoder registries are COPIED: setters, codec
//     registration and (from M2 on) hook registration on the clone never
//     affect the parent, and vice versa.
//   - The lifecycle is fresh: the clone starts open even if the parent was
//     closed, and closing either client does not affect the other.
//
// Clone belongs to the construction phase (A5): call it before issuing
// requests on the clone, never concurrently with in-flight requests on the
// source client.
func (c *Client) Clone() *Client {
	n := &Client{
		baseURL:    c.baseURL,
		name:       c.name,
		debug:      c.debug,
		httpClient: c.httpClient, // shared on purpose: one connection pool
		logger:     c.logger,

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
