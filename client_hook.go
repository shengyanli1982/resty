package resty

import (
	"context"
	"fmt"
	"net/http"
)

// Client-level hook registration API (M2-05; 11-api §2.3, hook spec §6.1,
// appendix B.9/appendix C).
//
// Registration semantics shared by every method in this file (hook spec
// §6.1.1):
//
//   - Append-only: a registration never replaces previously registered hooks
//     (G4). Pre-hooks and event hooks dispatch in registration order; the
//     post-hooks HK-002/HK-011 dispatch in reverse registration order by
//     default (escape hatch SetReverseResponseHooks, §6.3.1).
//   - A nil hook is ignored (not appended) and reported through a V(1) log
//     line; registration methods never panic. This defensive rule spares
//     callers the `if h != nil` guard for conditional registration.
//   - Construction-phase contract (A5, appendix F Q4, hook spec §6.1.3
//     implementation-suggested v1 convention): registration MUST complete
//     before the first request / Build — a registration afterwards does not
//     take effect. Every method below enforces this with a c.built guard and
//     turns into a silent no-op (returning the receiver unchanged) once the
//     client is frozen (D-27), which keeps the registries runtime read-only
//     and dispatchable without synchronization (12-perf §4.3); registering
//     concurrently with in-flight requests remains a data race. Unlike the
//     Layer 2 exception HK-007 (WrapTransport, registered in
//     client_transport.go) — whose post-freeze rejection IS recorded on the
//     deferred c.err channel and logged via logr.Error (11-api §2.1, T-86) —
//     an ignored Layer 1 registration does not touch c.err: the hook spec
//     §6.1.3 exception row routes only HK-007 through that channel.
//   - Every method returns the receiver for chaining.
//
// The hook point contracts themselves (trigger timing, short-circuit rules,
// panic handling, argument guarantees) are documented on the hook function
// types in hook.go and dispatched by hook_engine.go.

// BeforeRequestPlugin is the small plugin interface of the HK-001
// OnBeforeRequest hook point (hook spec appendix B.9). Client.Use detects it
// via a type assertion and registers the method as a RequestHook. Plugins
// implement only the events they care about (Go idiom, like io.Reader vs.
// io.WriterTo).
type BeforeRequestPlugin interface {
	OnBeforeRequest(ctx context.Context, req *Request) error
}

// AfterResponsePlugin is the small plugin interface of the HK-002
// OnAfterResponse hook point (hook spec appendix B.9). Client.Use detects it
// via a type assertion and registers the method as a ResponseHook.
type AfterResponsePlugin interface {
	OnAfterResponse(ctx context.Context, req *Request, resp *Response) error
}

// ErrorPlugin is the small plugin interface of the HK-003 OnError hook point
// (hook spec appendix B.9). Client.Use detects it via a type assertion and
// registers the method as an ErrorHook.
type ErrorPlugin interface {
	OnError(ctx context.Context, req *Request, resp *Response, err error)
}

// RetryConditionPlugin is the small plugin interface of the HK-004 retry
// condition hook point (hook spec appendix B.9). Client.Use detects it via a
// type assertion and registers ShouldRetry as a RetryConditionFunc.
type RetryConditionPlugin interface {
	ShouldRetry(ctx context.Context, req *Request, resp *Response, err error) bool
}

// RetryPlugin is the small plugin interface of the HK-005 OnRetry hook point
// (hook spec appendix B.9). Client.Use detects it via a type assertion and
// registers the method as a RetryHook.
type RetryPlugin interface {
	OnRetry(ctx context.Context, req *Request, resp *Response, err error, attempt int)
}

// RawRequestPlugin is the small plugin interface of the HK-010
// OnRequestBuilt hook point — the wire escape hatch (hook spec appendix B.9).
// Client.Use detects it via a type assertion and registers the method as a
// RawRequestHook.
type RawRequestPlugin interface {
	OnRequestBuilt(ctx context.Context, httpReq *http.Request) error
}

// Plugin is the aggregate plugin interface (hook spec appendix B.9, §6.1.4):
// implementing it is exactly equivalent to implementing
// BeforeRequestPlugin + AfterResponsePlugin + ErrorPlugin. It is pure
// syntactic sugar — Client.Use introduces no new execution semantics,
// ordering or priority for a Plugin beyond the three small interfaces it
// aggregates (T-23).
type Plugin interface {
	BeforeRequestPlugin
	AfterResponsePlugin
	ErrorPlugin
}

// Namer is the optional plugin identity interface (hook spec appendix B.9,
// §6.2): when a plugin passed to Client.Use implements it, the name is
// included in the V(2) registration log line.
type Namer interface{ Name() string }

// Versioner is the optional plugin identity interface (hook spec appendix
// B.9, §6.2): when a plugin passed to Client.Use implements it, the version
// is included in the V(2) registration log line.
type Versioner interface{ Version() string }

// OnBeforeRequest appends h to the Client-level HK-001 registry and returns c
// for chaining (11-api §2.3).
//
// HK-001 hooks run on every attempt after body encoding (HK-008) and before
// the request is sent, in registration order, Client-level hooks before
// Request-level ones (10-arch §4.4, T-01). A hook returning a non-nil error
// short-circuits the chain and triggers HK-003 (hook spec §4.1.1 HK-001). A
// nil h is ignored with a V(1) log line (§6.1.1). Registration MUST complete
// before the first request / Build; afterwards the call is a silent no-op
// (§6.1.3 v1 convention, D-27 — no c.err is recorded, see the file header).
func (c *Client) OnBeforeRequest(h RequestHook) *Client {
	if c.built {
		return c // frozen: post-Build registration does not take effect
	}
	if h == nil {
		c.logNilHook(HookIDOnBeforeRequest)
		return c
	}
	c.onBeforeRequest = append(c.onBeforeRequest, h)
	return c
}

// OnRequestBuilt appends h to the Client-level HK-010 registry and returns c
// for chaining (11-api §2.3).
//
// HK-010 hooks run on every attempt after the *http.Request is fully built
// and before RoundTrip, right after HK-001, in registration order; they see
// only the native *http.Request (enforced layering, hook spec §4.1.1 HK-010
// — the wire escape hatch). Resource responsibility: the hook MUST NOT
// close httpReq.Body — body ownership (original or hook-installed) stays
// with the engine (RawRequestHook, hook spec §5.4.3). A nil h is ignored
// with a V(1) log line (§6.1.1). Registration MUST complete before the
// first request / Build; afterwards the call is a silent no-op (§6.1.3 v1
// convention, D-27).
func (c *Client) OnRequestBuilt(h RawRequestHook) *Client {
	if c.built {
		return c // frozen: post-Build registration does not take effect
	}
	if h == nil {
		c.logNilHook(HookIDOnRequestBuilt)
		return c
	}
	c.onRequestBuilt = append(c.onRequestBuilt, h)
	return c
}

// OnAfterResponse appends h to the Client-level HK-002 registry and returns c
// for chaining (11-api §2.3).
//
// HK-002 hooks run after the response body is fully buffered and before
// decoding (HK-009), by default in reverse registration order with the
// Request-level segment exiting first (onion symmetry; escape hatch
// SetReverseResponseHooks(false), 10-arch §8.3, T-02/T-03). A hook returning
// a non-nil error short-circuits: that error becomes the final error and
// triggers HK-003 (hook spec §4.1.1 HK-002). A nil h is ignored with a V(1)
// log line (§6.1.1). Registration MUST complete before the first request /
// Build; afterwards the call is a silent no-op (§6.1.3 v1 convention, D-27).
func (c *Client) OnAfterResponse(h ResponseHook) *Client {
	if c.built {
		return c // frozen: post-Build registration does not take effect
	}
	if h == nil {
		c.logNilHook(HookIDOnAfterResponse)
		return c
	}
	c.onAfterResponse = append(c.onAfterResponse, h)
	return c
}

// OnError appends h to the Client-level HK-003 registry and returns c for
// chaining (11-api §2.3).
//
// HK-003 hooks run exactly once when the request finally fails, in
// registration order (hook spec §4.1.1 HK-003). They are event-style and
// void: they observe the failure and MUST NOT influence the final error. A
// nil h is ignored with a V(1) log line (§6.1.1). Registration MUST complete
// before the first request / Build; afterwards the call is a silent no-op
// (§6.1.3 v1 convention, D-27).
func (c *Client) OnError(h ErrorHook) *Client {
	if c.built {
		return c // frozen: post-Build registration does not take effect
	}
	if h == nil {
		c.logNilHook(HookIDOnError)
		return c
	}
	c.onError = append(c.onError, h)
	return c
}

// AddRetryCondition appends f to the Client-level HK-004 registry and returns
// c for chaining (11-api §2.3).
//
// HK-004 predicates run in registration order after every attempt that
// produced a response or an error and OR-reduce to the retry decision; the
// engine may early-exit after the first true unless
// SetRetryConditionExhaustive(true) forces full evaluation (hook spec
// §6.3.1, §6.4.2a). Predicates MUST be pure decisions: no I/O, no argument
// mutation, no sleeping. A nil f is ignored with a V(1) log line (§6.1.1).
// Registration MUST complete before the first request / Build; afterwards the
// call is a silent no-op (§6.1.3 v1 convention, D-27).
func (c *Client) AddRetryCondition(f RetryConditionFunc) *Client {
	if c.built {
		return c // frozen: post-Build registration does not take effect
	}
	if f == nil {
		c.logNilHook(HookIDRetryCondition)
		return c
	}
	c.retryConditions = append(c.retryConditions, f)
	return c
}

// OnRetry appends h to the Client-level HK-005 registry and returns c for
// chaining (11-api §2.3).
//
// HK-005 hooks run after a retry has been decided and the backoff wait has
// completed, before the next attempt's HK-008/HK-001, in registration order;
// the attempt argument is 1-based (hook spec §4.1.1 HK-005, appendix F Q2).
// They are event-style and void. A nil h is ignored with a V(1) log line
// (§6.1.1). Registration MUST complete before the first request / Build;
// afterwards the call is a silent no-op (§6.1.3 v1 convention, D-27).
func (c *Client) OnRetry(h RetryHook) *Client {
	if c.built {
		return c // frozen: post-Build registration does not take effect
	}
	if h == nil {
		c.logNilHook(HookIDOnRetry)
		return c
	}
	c.onRetry = append(c.onRetry, h)
	return c
}

// OnPanic appends h to the Client-level HK-006 registry and returns c for
// chaining (11-api §2.3).
//
// HK-006 hooks run when the engine recovers a panic from a Layer 1 hook or
// built-in middleware, in registration order (hook spec §4.1.1 HK-006).
// Registration is Client-level only — there is deliberately no Request-level
// OnPanic (11-api §3.6, appendix B.6). A nil h is ignored with a V(1) log
// line (§6.1.1). Registration MUST complete before the first request /
// Build; afterwards the call is a silent no-op (§6.1.3 v1 convention, D-27).
func (c *Client) OnPanic(h PanicHook) *Client {
	if c.built {
		return c // frozen: post-Build registration does not take effect
	}
	if h == nil {
		c.logNilHook(HookIDOnPanic)
		return c
	}
	c.onPanic = append(c.onPanic, h)
	return c
}

// OnAfterDecode appends h to the Client-level HK-011 registry and returns c
// for chaining (11-api §2.3, hook spec appendix B.16/F Q1).
//
// HK-011 hooks run after the HK-009 decoder finished and before the response
// is returned to the caller (they are not called when decoding was skipped),
// by default in reverse registration order like HK-002 — both are controlled
// by SetReverseResponseHooks (hook spec §4.1.1 HK-011, §6.3.1). They are
// event-style and void: read-only observation of the decode outcome. A nil h
// is ignored with a V(1) log line (§6.1.1).
//
// The parameter type is AfterDecodeHook — the five-parameter void signature
// of hook spec appendix B.16 as defined in hook.go, which the engine
// dispatches with the decoded result and the decode error. (The older
// ResponseHook alias for HK-011 in 11-api §2.3/§5 is superseded by B.16 and
// appendix C.)
//
// Registration MUST complete before the first request / Build; afterwards
// the call is a silent no-op (§6.1.3 v1 convention, D-27).
func (c *Client) OnAfterDecode(h AfterDecodeHook) *Client {
	if c.built {
		return c // frozen: post-Build registration does not take effect
	}
	if h == nil {
		c.logNilHook(HookIDOnAfterDecode)
		return c
	}
	c.onAfterDecode = append(c.onAfterDecode, h)
	return c
}

// Use registers p as a plugin and returns c for chaining (11-api §2.3, hook
// spec §6.1.4, appendix B.9): it probes via type assertions which small
// plugin interfaces p implements and registers the corresponding hooks
// individually.
//
// Use is pure syntactic sugar — the effect is exactly equivalent to calling
// the matching registration methods with p's method values (T-23); it
// introduces no new execution semantics, ordering or priority. Probed
// interfaces: BeforeRequestPlugin (HK-001), AfterResponsePlugin (HK-002),
// ErrorPlugin (HK-003), RetryConditionPlugin (HK-004, ShouldRetry),
// RetryPlugin (HK-005) and RawRequestPlugin (HK-010). A type implementing
// the aggregate Plugin interface therefore registers HK-001, HK-002 and
// HK-003. CompatibilityChecker-style version negotiation is deliberately not
// probed in v1 (§6.2/§9.3: default is no detection; compile-time type
// checking suffices, N2).
//
// Multiple plugins are registered through multiple Use calls; the hook order
// equals the call order (§6.1.4). Use(nil) is ignored with a V(1) log line.
// A non-nil p implementing none of the known interfaces is rejected: the
// failure is recorded on the deferred configuration error channel (c.err —
// Build and every later execution return it) and logged via logr.Error; Use
// never panics (T-24, §6.1.4). When p implements Namer and/or Versioner,
// the identity is included in a V(2) registration log line (§6.2).
//
// Registration MUST complete before the first request / Build; afterwards
// the call is a silent no-op — the plugin is not probed and not registered
// (§6.1.3 v1 convention, D-27).
func (c *Client) Use(p any) *Client {
	if c.built {
		return c // frozen: post-Build registration does not take effect
	}
	if p == nil {
		if c.logger.V(1).Enabled() {
			c.logger.V(1).Info("resty: nil plugin ignored")
		}
		return c
	}
	matched := false
	if pl, ok := p.(BeforeRequestPlugin); ok {
		c.OnBeforeRequest(pl.OnBeforeRequest)
		matched = true
	}
	if pl, ok := p.(AfterResponsePlugin); ok {
		c.OnAfterResponse(pl.OnAfterResponse)
		matched = true
	}
	if pl, ok := p.(ErrorPlugin); ok {
		c.OnError(pl.OnError)
		matched = true
	}
	if pl, ok := p.(RetryConditionPlugin); ok {
		c.AddRetryCondition(pl.ShouldRetry)
		matched = true
	}
	if pl, ok := p.(RetryPlugin); ok {
		c.OnRetry(pl.OnRetry)
		matched = true
	}
	if pl, ok := p.(RawRequestPlugin); ok {
		c.OnRequestBuilt(pl.OnRequestBuilt)
		matched = true
	}
	if !matched {
		// T-24: record the error and never panic. Hook spec §6.1.4: the
		// rejection MUST be recorded on the deferred client error channel
		// (c.err) AND logged via logr.Error — recordDeferredError does both
		// (client.go, §6.1.3/§6.5.5): Build and every execution return the
		// recorded error until a new Client is derived via Clone (§6.4.4).
		c.recordDeferredError(fmt.Errorf(
			"resty: Use: %T implements no plugin interface: the registration is rejected and no hook was added; implement at least one plugin interface", p))
		return c
	}
	// Optional identity annotation (§6.2 SHOULD): report Name()/Version() in
	// the V(2) registration log when the plugin implements the optional
	// capability interfaces. Level check first (13-obs §2.4).
	if c.logger.V(2).Enabled() {
		n, hasName := p.(Namer)
		v, hasVersion := p.(Versioner)
		if hasName || hasVersion {
			name, version := "", ""
			if hasName {
				name = n.Name()
			}
			if hasVersion {
				version = v.Version()
			}
			c.logger.V(2).Info("resty: plugin registered",
				"plugin_name", name, "plugin_version", version)
		}
	}
	return c
}

// logNilHook emits the V(1) notice required by hook spec §6.1.1 when a
// Client-level registration method receives a nil hook: the registration is
// ignored (defensive design for conditional registration) and never panics.
// Called on the cold registration path only; the message is a literal
// constant and the keys follow 13-obs §2.3 (hook_id, level).
func (c *Client) logNilHook(hookID string) {
	if c.logger.V(1).Enabled() {
		c.logger.V(1).Info("resty: nil hook ignored",
			"hook_id", hookID, "level", "client")
	}
}
