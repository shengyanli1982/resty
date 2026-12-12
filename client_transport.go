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

// Rejection reason clauses of the post-Build setter message (P1-3): the
// transport setters froze the HK-007 decoration chain, while the engine-config
// setters in client.go (timeouts, observability sinks, hook dispatch escape
// switches) froze configuration values the execute path reads lock-free (A5).
// Each setter reports the reason that is truthful for it, keeping the rendered
// error in the "resty: <setter>: <reason>: <remedy>" house style.
const (
	frozenReasonTransport = "the transport chain is already frozen"
	frozenReasonConfig    = "the client configuration is frozen"
)

// rejectFrozenSetter enforces the Build freeze for the configuration setters
// (hook spec §6.5.5: "首次 Do() 后调用任一 CFG-002 setter MUST 记录 c.err 并在
// 下次 Do() 返回该 error + logr.Error()；MUST NOT panic，MUST NOT 静默忽略";
// §6.6 extends the same contract to CFG-001/CFG-003 and §6.4.2a freezes the
// two dispatch escape switches). It reports whether the caller MUST abort the
// mutation because the configuration is already frozen: when true, the
// rejection has been recorded on the deferred configuration error channel
// (c.err, sticky) and logged via logr.Error (both through
// recordDeferredError), exactly like the WrapTransport post-freeze path
// (P1-3). reason selects the truthful clause for the frozen domain
// (frozenReasonTransport for the transport setters, frozenReasonConfig for the
// client.go engine-config setters).
func (c *Client) rejectFrozenSetter(setter, reason string) bool {
	if !c.built {
		return false
	}
	c.recordDeferredError(errors.New(
		"resty: " + setter + " after Build has no effect: " + reason + "; construct a new Client via Clone to change it"))
	return true
}

// SetHTTPClient replaces the underlying *http.Client wholesale (CFG-002,
// 11-api §2.2). resty's retry and three-layer timeout semantics stay in
// force on the replaced client: they are enforced by the engine around each
// attempt via context deadlines, not via http.Client.Timeout. The injected
// client's lifecycle belongs to the caller — Close (11-api §2.5, wired in
// M3-04) only ever delegates CloseIdleConnections to its Transport and MUST
// NOT release any of its other resources.
//
// A nil hc is ignored with a V(1) log line (F-B4, aligned with the
// library-wide nil-registration policy of the hook/codec setters, P2-3): the
// httpClient in service stays untouched — storing nil would poison the
// client, since execute/Build, Close, Clone and SetTLSClientConfig all
// dereference httpClient. The deferred error channel is NOT used; the client
// stays fully usable (A7: setters never fail).
//
// Call it before Build (explicit or the implicit first-request build): Build
// freezes the transport decoration chain into the httpClient present at that
// moment, so a client injected afterwards does not carry the chain. After the
// freeze the call is rejected on the deferred error channel and does NOT take
// effect (hook spec §6.5.5, P1-3). Per A5 all configuration completes before
// the first request is issued.
func (c *Client) SetHTTPClient(hc *http.Client) *Client {
	if c.rejectFrozenSetter("SetHTTPClient", frozenReasonTransport) {
		return c
	}
	if hc == nil {
		// F-B4: ignore + V(1) log, matching the Use(nil) / nil-codec
		// rejection style (P2-3). The original httpClient, baseTransport
		// and ownership flag all stay in service untouched.
		if c.logger.V(1).Enabled() {
			c.logger.V(1).Info("resty: nil http.Client ignored")
		}
		return c
	}
	c.httpClient = hc
	// Capture the injected client's transport as the undecorated chain base
	// (P0-1): a later Build wraps THIS, never a re-read of the decorated
	// httpClient.Transport, and a Clone copies it as the clone's pristine base.
	c.baseTransport = hc.Transport
	// The base is now user-owned: Close MUST NOT sweep it directly
	// (P2-11) — the injected client's single CloseIdleConnections
	// delegation stays the only lifecycle operation on it (T-116).
	c.ownsBaseTransport = false
	return c
}

// SetTransport sets the RoundTripper the underlying http.Client dispatches
// through (F20 pass-through, T-167). It is the escape hatch for custom
// transports such as HTTP/3 round trippers (F36). Build later uses this
// transport as the base of the HK-007 decoration chain; passing nil restores
// the http.DefaultTransport base semantics (10-arch §4.6). After the freeze
// the call is rejected on the deferred error channel and does NOT take effect
// (hook spec §6.5.5, P1-3).
func (c *Client) SetTransport(rt http.RoundTripper) *Client {
	if c.rejectFrozenSetter("SetTransport", frozenReasonTransport) {
		return c
	}
	c.httpClient.Transport = rt
	// Record rt as the undecorated chain base (P0-1); nil clears it so
	// buildTransport falls back to http.DefaultTransport (10-arch §4.6).
	c.baseTransport = rt
	// The base is now user-injected (or the global fallback): resty's own
	// New() clone — never used, never pooled a connection — is dropped, and
	// Close MUST NOT claim ownership of the caller's transport (P2-11).
	c.ownsBaseTransport = false
	return c
}

// SetTLSClientConfig passes cfg through to the TLS configuration of the
// underlying *http.Transport without touching any other field of an injected
// http.Client (11-api §2.2, T-168). When no transport is configured yet, a
// clone of http.DefaultTransport carrying cfg is installed — the global
// http.DefaultTransport itself is never mutated. The same clone-first rule
// applies when the transport in service IS the global http.DefaultTransport
// itself (injected e.g. via SetHTTPClient, F-B3): cfg lands on a private
// resty-owned clone and the global stays untouched; any OTHER injected
// *http.Transport receives cfg in place (F20 pass-through). When a custom
// non-*http.Transport RoundTripper is installed (e.g. via SetTransport), that
// transport owns its TLS configuration and cfg is ignored, reported by a
// logr.Error line (hook spec §6.5.1 "否则记 Error() 并忽略"; the setter still
// never fails or panics, A7 — the rejection channel is NOT used because the
// next request stays legal, L5 recheck §六). The same applies when the global
// http.DefaultTransport itself was replaced by a non-*http.Transport
// RoundTripper (APM-style instrumentation, P2-1): the comma-ok assertion
// keeps the setter panic-free, the transport stays nil so buildTransport
// falls back to http.DefaultTransport (10-arch §4.6), and the ignore event is
// logged via logr.Error. After the freeze the call is rejected on the
// deferred error channel and does NOT take effect (hook spec §6.5.5, P1-3).
func (c *Client) SetTLSClientConfig(cfg *tls.Config) *Client {
	if c.rejectFrozenSetter("SetTLSClientConfig", frozenReasonTransport) {
		return c
	}
	switch t := c.httpClient.Transport.(type) {
	case *http.Transport:
		if t == http.DefaultTransport {
			// F-B3: the transport in service IS the global
			// http.DefaultTransport itself (injected e.g. via
			// SetHTTPClient(&http.Client{Transport:
			// http.DefaultTransport})). The F20 in-place pass-through below
			// would mutate the global — process-wide TLS pollution,
			// contradicting this setter's own "the global
			// http.DefaultTransport itself is never mutated" contract. Clone
			// first and install the clone with the nil-branch semantics: a
			// fresh resty-owned private base carrying cfg (resty created the
			// clone ⇒ ownsBaseTransport=true, so Close's direct sweep covers
			// its pool, P2-11). baseTransport MUST be updated as well: Build
			// wraps baseTransport (P0-1), so leaving it at the global would
			// rebuild the chain over the un-configured DefaultTransport and
			// silently drop the clone.
			cloned := t.Clone()
			cloned.TLSClientConfig = cfg
			c.httpClient.Transport = cloned
			c.baseTransport = cloned
			c.ownsBaseTransport = true
			return c
		}
		t.TLSClientConfig = cfg
		// Keep baseTransport pointing at the same *http.Transport so a Clone
		// carries the TLS config; only needed when no setter captured it yet
		// (direct-field-injection path), otherwise it already equals t. The
		// transport in service here is user-provided (injected through the
		// httpClient), so the resty-owned-base flag stays untouched (P2-11:
		// Close's extra sweep applies only to resty's own clones).
		if c.baseTransport == nil {
			c.baseTransport = t
		}
	case nil:
		// http.DefaultTransport is an http.RoundTripper; the concrete
		// *http.Transport exposes Clone. The comma-ok assertion tolerates
		// APM-style replacements of the global (P2-1): setters never panic
		// (A7). Clone deep-copies, so the global DefaultTransport is never
		// mutated (only this client's transport).
		dt, ok := http.DefaultTransport.(*http.Transport)
		if !ok {
			// Leave the transport nil so buildTransport falls back to the
			// global http.DefaultTransport (10-arch §4.6); cfg cannot be
			// applied to an opaque RoundTripper. Report the ignore event at
			// Error level (hook spec §6.5.1) — deliberately NOT via
			// recordDeferredError: the next request stays legal, so failing
			// it would exceed the §6.5.1 "忽略" semantics (L5 recheck §六).
			c.logger.Error(
				errors.New("resty: SetTLSClientConfig ignored: http.DefaultTransport is not an *http.Transport"),
				"resty: SetTLSClientConfig ignored")
			return c
		}
		cloned := dt.Clone()
		cloned.TLSClientConfig = cfg
		c.httpClient.Transport = cloned
		c.baseTransport = cloned // the fresh clone is the undecorated base (P0-1)
		c.ownsBaseTransport = true
	default:
		// A custom non-*http.Transport RoundTripper manages its own TLS
		// configuration: cfg is objectively inapplicable, so it is ignored
		// and the ignore event is reported at Error level (hook spec §6.5.1
		// "否则记 Error() 并忽略", L5 recheck §六 — logr.Error only, NOT
		// recordDeferredError: the next request stays legal).
		c.logger.Error(
			errors.New("resty: SetTLSClientConfig ignored: the installed RoundTripper is not an *http.Transport"),
			"resty: SetTLSClientConfig ignored")
	}
	return c
}

// SetCheckRedirect sets the redirect policy of the underlying http.Client
// (F20 pass-through, T-169). Dispatch always flows through http.Client.Do,
// so the policy applies to every request and every retry attempt, on top of
// the decorated transport chain (10-arch §7). After the freeze the call is
// rejected on the deferred error channel and does NOT take effect (hook spec
// §6.5.5, P1-3).
func (c *Client) SetCheckRedirect(f func(*http.Request, []*http.Request) error) *Client {
	if c.rejectFrozenSetter("SetCheckRedirect", frozenReasonTransport) {
		return c
	}
	c.httpClient.CheckRedirect = f
	return c
}

// SetCookieJar sets the cookie jar of the underlying http.Client (F20
// pass-through, T-170); the jar then manages cookies across requests.
// Dispatch always flows through http.Client.Do, so jar semantics keep
// working above the decorated transport chain (T-169/T-170 share the same
// guarantee). After the freeze the call is rejected on the deferred error
// channel and does NOT take effect (hook spec §6.5.5, P1-3).
func (c *Client) SetCookieJar(jar http.CookieJar) *Client {
	if c.rejectFrozenSetter("SetCookieJar", frozenReasonTransport) {
		return c
	}
	c.httpClient.Jar = jar
	return c
}

// WrapTransport registers an HK-007 Layer 2 transport wrapper, appended in
// registration order (11-api §2.3). Wrappers compose into the onion chain
// wrapper[0](wrapper[1](...wrapper[N](base))) — the first-registered wrapper
// is outermost and sees every request first (T-165). Each wrapper MUST honor
// the http.RoundTripper contract and MUST return a non-nil RoundTripper
// (hook.go HK-007); a nil result is ignored and logged when the chain is
// built. A nil w is ignored with a V(1) log line, matching the nil policy of
// the eight hook registration APIs (hook spec §6.1.1, client_hook.go) — it is
// never appended, so buildTransport can never call a nil func and panic
// (P1-1).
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
	if c.rejectFrozenSetter("WrapTransport", frozenReasonTransport) {
		// The chain is frozen; the wrapper never joins it (T-86 negative
		// assertion). rejectFrozenSetter already recorded the sticky c.err and
		// emitted the logr.Error line (hook spec §6.1.3, T-17).
		return c
	}
	if w == nil {
		// P1-1: ignore + V(1) log, aligned with the eight hook registration
		// APIs (client_hook.go logNilHook). Appending nil would make the first
		// request panic inside buildTransport (nil func call) and — because the
		// panic escapes the engine — corrupt the Build state machine.
		c.logNilHook(HookIDWrapTransport)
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
		// P1-1②: set built BEFORE building the chain. Go's sync.Once treats a
		// panicking f as done, so if a wrapper's construction ever panicked the
		// old "build-then-set" order left built==false while the Once was
		// already consumed — a permanent limbo where the D-27 freeze guard never
		// arms and post-freeze registrations slip through. Setting built first
		// guarantees the freeze is recorded no matter what buildTransport does.
		// buildTransport reads the pristine baseTransport (P0-1), so this order
		// does not affect chain correctness on the normal path. (The nil-wrapper
		// panic source itself is removed by WrapTransport's nil guard, P1-1①.)
		c.built = true
		// F-B1: this is the field's ONLY runtime write — guard it with
		// transportMu against Close's concurrent read (a Close racing the
		// first implicit Build). The chain is composed OUTSIDE the lock
		// (user wrapper code must not run under it); the hot path never
		// takes the lock — httpClient.Do's read happens-after this write
		// via buildOnce (sync.Once happens-before).
		chain := c.buildTransport()
		c.transportMu.Lock()
		// F-B (Close ∥ first-Build sweep escape): re-check the lifecycle
		// flag under the SAME lock Close reads Transport under, and refuse
		// the installation when the client died while the chain was being
		// composed. Without this guard, a Close whose CAS landed between
		// execute's entry check and this point reads Transport == nil,
		// skips the sweep and completes; the install then proceeds, the
		// request succeeds, its connection parks in the idle pool and NO
		// one sweeps it (2 resident goroutines per connection leak until
		// IdleConnTimeout self-heals).
		//
		// Timing closure — both sides serialize on transportMu, so exactly
		// one of the following holds for every interleaving of Close's CAS
		// against this critical section:
		//  ① Close's CAS precedes this closed-read: closed reads true, the
		//    chain is NOT installed; Close's own locked read saw Transport
		//    nil and skipped the sweep. A refused install opens no
		//    connection, so nothing leaks, and execute surfaces
		//    ErrClientClosed (the entry-check sentinel, 11-api §2.5 —
		//    "requests after Close MUST fail" keeps one error identity).
		//  ② This closed-read precedes the CAS: the chain is installed;
		//    Close's locked read then happens after this critical section
		//    released the lock, observes the chain and sweeps it — the
		//    pre-F-B behavior, unchanged. (A CAS landing between this read
		//    and the write below is still inside Build's critical section,
		//    so Close blocks on the lock and reads the installed chain.)
		// ③ An already-built client never re-enters this Do body
		//    (buildOnce idempotence, T-102): existing clients — including
		//    built-then-closed ones, whose Close sweep already ran — are
		//    unaffected.
		//
		// The refusal is recorded on the sticky deferred error channel
		// (first error wins, the recordDeferredError discipline) so every
		// later Build() call and the racing execute() report the same
		// sentinel the execute entry check returns.
		if c.closed.Load() {
			c.transportMu.Unlock()
			if c.err == nil {
				c.err = ErrClientClosed
			}
			return
		}
		c.httpClient.Transport = chain
		c.transportMu.Unlock()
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
	// The freeze itself has no failure condition in v1; the only errors Build
	// can report are the sticky deferred configuration error (T-17) and the
	// F-B closed-client refusal (ErrClientClosed) — both also make the
	// implicit build in middleware execute short-circuit.
	return c.err
}
