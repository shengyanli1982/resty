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

		reverseResponseHooks: c.reverseResponseHooks,
		errorOnNon2xx:        c.errorOnNon2xx,
		requestBodyLimit:     c.requestBodyLimit,
		responseBodyLimit:    c.responseBodyLimit,
		allowHostOverride:    c.allowHostOverride,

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
