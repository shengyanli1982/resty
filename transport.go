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
// defaulting to http.DefaultTransport when none is configured, wrapped by
// the registered HK-007 transport wrappers into the onion chain
//
//	wrapper[0](wrapper[1](...wrapper[N](base)))
//
// The first-registered wrapper ends up outermost and sees every request
// first (T-165); the last-registered one sits directly on top of the base.
// Build (client_transport.go) freezes the result into httpClient.Transport
// exactly once (sync.Once; the first request builds implicitly via the
// engine, wired in M2-08). The engine dispatch path (httpClient.Do) stays
// untouched, so redirect and cookie-jar semantics keep working above the
// chain (T-169/T-170).
func (c *Client) buildTransport() http.RoundTripper {
	base := c.httpClient.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	// Wrap in reverse registration order: each step puts wrapper[i] around
	// the chain built so far, leaving wrapper[0] outermost. This runs once
	// per client (Build, sync.Once) and is never a hot path (G-08); the
	// resulting chain itself adds no per-request allocation beyond what the
	// registered wrappers do.
	for i := len(c.transportWrappers) - 1; i >= 0; i-- {
		wrapped := c.transportWrappers[i](base)
		if wrapped == nil {
			// HK-007 contract (hook.go): a wrapper MUST return non-nil; a
			// nil result is ignored — the chain keeps the RoundTripper
			// built so far — and logged. Info level, not Error: the build
			// continues, so this is not an unrecoverable failure returned
			// to the user (13-obs §2.2 rule 1).
			c.logger.Info("transport wrapper returned nil; ignored",
				"hook_id", HookIDWrapTransport,
				"index", i,
				"client_name", c.name,
			)
			continue
		}
		base = wrapped
	}
	return base
}
