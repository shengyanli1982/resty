package resty

import (
	"crypto/tls"
	"errors"
	"net/http"
)

// Client-level Layer 2 (transport) configuration surface (10-arch file
// layout): the stdlib pass-through setters (F20: fields the standard library
// already exposes are passed through without a second abstraction), the
// HK-007 WrapTransport registration and the Build freeze.

// SetHTTPClient replaces the underlying *http.Client wholesale (CFG-002,
// 11-api §2.2). resty's retry and three-layer timeout semantics stay in
// force on the replaced client: they are enforced by the engine around each
// attempt via context deadlines, not via http.Client.Timeout. The injected
// client's lifecycle belongs to the caller — Close (11-api §2.5, wired in
// M3-04) only ever calls CloseIdleConnections on it and MUST NOT release any
// of its other resources.
//
// Call it before Build (explicit or the implicit first-request build): Build
// freezes the transport decoration chain into the httpClient present at that
// moment, so a client injected afterwards does not carry the chain. Per A5
// all configuration completes before the first request is issued.
func (c *Client) SetHTTPClient(hc *http.Client) *Client {
	c.httpClient = hc
	return c
}

// SetTransport sets the RoundTripper the underlying http.Client dispatches
// through (F20 pass-through, T-167). It is the escape hatch for custom
// transports such as HTTP/3 round trippers (F36). Build later uses this
// transport as the base of the HK-007 decoration chain; passing nil restores
// the http.DefaultTransport base semantics (10-arch §4.6).
func (c *Client) SetTransport(rt http.RoundTripper) *Client {
	c.httpClient.Transport = rt
	return c
}

// SetTLSClientConfig passes cfg through to the TLS configuration of the
// underlying *http.Transport without touching any other field of an injected
// http.Client (11-api §2.2, T-168). When no transport is configured yet, a
// clone of http.DefaultTransport carrying cfg is installed — the global
// http.DefaultTransport itself is never mutated. When a custom
// non-*http.Transport RoundTripper is installed (e.g. via SetTransport), that
// transport owns its TLS configuration and cfg is ignored: setters never fail
// (A7), validation and diagnostics are deferred to the execute path.
func (c *Client) SetTLSClientConfig(cfg *tls.Config) *Client {
	switch t := c.httpClient.Transport.(type) {
	case *http.Transport:
		t.TLSClientConfig = cfg
	case nil:
		// http.DefaultTransport is an http.RoundTripper; the concrete
		// *http.Transport exposes Clone. Clone deep-copies, so the global
		// DefaultTransport is never mutated (only this client's transport).
		cloned := http.DefaultTransport.(*http.Transport).Clone()
		cloned.TLSClientConfig = cfg
		c.httpClient.Transport = cloned
	}
	return c
}

// SetCheckRedirect sets the redirect policy of the underlying http.Client
// (F20 pass-through, T-169). Dispatch always flows through http.Client.Do,
// so the policy applies to every request and every retry attempt, on top of
// the decorated transport chain (10-arch §7).
func (c *Client) SetCheckRedirect(f func(*http.Request, []*http.Request) error) *Client {
	c.httpClient.CheckRedirect = f
	return c
}

// SetCookieJar sets the cookie jar of the underlying http.Client (F20
// pass-through, T-170); the jar then manages cookies across requests.
// Dispatch always flows through http.Client.Do, so jar semantics keep
// working above the decorated transport chain (T-169/T-170 share the same
// guarantee).
func (c *Client) SetCookieJar(jar http.CookieJar) *Client {
	c.httpClient.Jar = jar
	return c
}

// WrapTransport registers an HK-007 Layer 2 transport wrapper, appended in
// registration order (11-api §2.3). Wrappers compose into the onion chain
// wrapper[0](wrapper[1](...wrapper[N](base))) — the first-registered wrapper
// is outermost and sees every request first (T-165). Each wrapper MUST honor
// the http.RoundTripper contract and MUST return a non-nil RoundTripper
// (hook.go HK-007); a nil result is ignored and logged when the chain is
// built.
//
// Registration is construction-phase only (A5): after Build — whether called
// explicitly or triggered implicitly by the first request — registration
// MUST NOT take effect (hook spec §6.1.3 HK-007 exception: a partially
// re-decorated chain would send some requests through the new chain and
// others through the old one). The rejection is recorded on the deferred
// configuration error channel (c.err) and logged via logr.Error; every
// subsequent execution returns the recorded error (T-17). The freeze cannot
// be rolled back — derive a new Client via Clone and register there
// (hook spec §6.4.4).
func (c *Client) WrapTransport(w TransportWrapper) *Client {
	if c.built {
		// The chain is frozen; the wrapper never joins it (T-86 negative
		// assertion). Record + Error log + surface on the next Do()
		// (hook spec §6.1.3, T-17).
		c.recordDeferredError(errors.New(
			"resty: WrapTransport after Build has no effect: the transport chain is already frozen; construct a new Client via Clone to change it"))
		return c
	}
	c.transportWrappers = append(c.transportWrappers, w)
	return c
}

// Build freezes the transport decoration chain (HK-007, 11-api §2.1): it
// wraps the base RoundTripper with every registered TransportWrapper
// (buildTransport, 10-arch §4.6) and installs the result into the underlying
// http.Client's Transport, so the engine dispatch path (httpClient.Do) stays
// untouched and redirect/cookie-jar semantics keep working (T-169/T-170).
//
// Build is idempotent (sync.Once, T-102): the chain is computed and
// installed exactly once; the second and any later call is a no-op returning
// nil, and MUST NOT panic. After the freeze, Hook, Codec and TransportWrapper
// registrations no longer take effect (A5, T-86) — the registries become
// runtime read-only, which is what lets the hot path read them without
// locking (12-perf §4.3).
//
// Callers MAY Build explicitly before the first request to lock the
// configuration; otherwise the engine calls Build implicitly before
// dispatching the client's first request (middleware execute) and sync.Once
// guarantees a single installation even when concurrent first requests race
// (T-85).
//
// The error result reports the deferred configuration error channel (A7:
// setters never fail; validation is reported at Execute()/Build() time): a
// registration rejected after the freeze — e.g. WrapTransport on a built
// chain (hook spec §6.1.3/§6.5.5) — is recorded on the client and returned
// by this and every later Build call, and by every execution, until a new
// Client is derived via Clone (§6.4.4). With no recorded error Build always
// returns nil.
func (c *Client) Build() error {
	c.buildOnce.Do(func() {
		c.httpClient.Transport = c.buildTransport()
		c.built = true
		// The transport freeze is an operator-visible state change, logged
		// at Info V=0 (13-obs §2.2: "关键状态变化（Client 关闭、Transport
		// 固化）"). logr.Discard() (the New default) makes this a no-op.
		// Structured fields are restricted to the §2.3 whitelist: the
		// wrapper count has no whitelisted name and §2.4 forbids folding
		// values into the (literal-constant) message text, so it is
		// omitted — the registered wrappers are observable through the
		// HK-007 registration API itself (M3-05 review finding).
		c.logger.Info("transport chain built",
			"client_name", c.name,
		)
	})
	// The freeze itself has no failure condition in v1; the only error Build
	// can report is the sticky deferred configuration error (T-17), which
	// also makes the implicit build in middleware execute short-circuit.
	return c.err
}
