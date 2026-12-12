package resty

import (
	"fmt"
	"net/http"
)

// roundTripperFunc adapts an ordinary function to the http.RoundTripper
// interface, mirroring net/http.HandlerFunc. The transport decoration chain
// (M2-06) and transport-level engine tests build on it.
type roundTripperFunc func(req *http.Request) (*http.Response, error)

// RoundTrip implements http.RoundTripper by calling f(req).
func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// buildTransport resolves the RoundTripper that requests are dispatched
// through (10-arch §4.6): the base is the client's UNDECORATED baseTransport
// (P0-1 — captured by SetTransport/SetHTTPClient/SetTLSClientConfig, never
// rewritten by Build), falling back to the underlying http.Client transport
// for the direct-field-injection path and finally to http.DefaultTransport
// when none is configured. Reading baseTransport instead of the (possibly
// already decorated) httpClient.Transport is what keeps a Clone's implicit
// Build from re-decorating the parent's frozen chain. The base is wrapped by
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
	base := c.baseTransport
	if base == nil {
		// No explicit base captured: honor a directly-installed httpClient
		// transport (the in-package test path assigns c.httpClient.Transport
		// without going through a setter). This fallback is safe against the
		// P0-1 double-wrap even for a baseTransport==nil client: buildTransport
		// runs INSIDE Build's sync.Once and BEFORE the decorated result is
		// written back to httpClient.Transport, so on the owning client this
		// still reads the pristine base; and Clone sets the clone's
		// httpClient.Transport to the parent's undecorated baseTransport (nil
		// here), so the clone's own fallback likewise reads an undecorated base.
		base = c.httpClient.Transport
	}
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
			// nil result is a contract violation — the engine ignores the
			// wrapper (the chain keeps the RoundTripper built so far) and
			// MUST record the event via logr.Error() (hook spec §4.1.1
			// HK-007 "nil 处理", §4.3.3, T-16; Orchestrator ruling D-28a —
			// the hook spec prevails over the 13-obs §2.2 rule-1 reading).
			// The build itself continues, so the error is not returned to
			// the user; the fmt construction runs once per Build (cold).
			c.logger.Error(
				fmt.Errorf("resty: transport wrapper %d returned nil; ignored (HK-007 MUST return non-nil)", i),
				"transport wrapper returned nil; ignored",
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
