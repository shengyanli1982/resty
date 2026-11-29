package resty

import "net/http"

// roundTripperFunc adapts an ordinary function to the http.RoundTripper
// interface, mirroring net/http.HandlerFunc. The transport decoration chain
// (M2-06) and transport-level engine tests build on it.
type roundTripperFunc func(req *http.Request) (*http.Response, error)

// RoundTrip implements http.RoundTripper by calling f(req).
func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// buildTransport resolves the RoundTripper that requests are dispatched
// through (10-arch §4.6): the base is the underlying http.Client transport,
// defaulting to http.DefaultTransport when none is configured.
//
// M1 minimal subset: no transport wrappers exist yet, so the base is
// returned as-is. M2-06 completes the onion decoration chain
// (wrapper[0](wrapper[1](...wrapper[N](base)))) and freezes it via Build()
// (sync.Once; the first request builds implicitly), installing the result
// into httpClient.Transport — the engine dispatch path (httpClient.Do) stays
// untouched, so redirect and cookie-jar semantics keep working (T-169).
func (c *Client) buildTransport() http.RoundTripper { //nolint:unused // wired in M2-06 (transport decoration chain, T-165)
	base := c.httpClient.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	// M2-06: wrap base with the registered transportWrappers here, in
	// reverse registration order (the last registered wrapper sits
	// innermost, directly on top of base).
	return base
}
