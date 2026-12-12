package resty

import (
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
)

// Version is the resty library version (hook spec §6.2: the constant MUST
// exist for plugins and log annotations). Plugins MAY compare it in a
// CompatibleWith(restyVersion) check; the engine itself performs no version
// negotiation in v1 (§6.2: compile-time type checking suffices, N2).
const Version = "1.0.0"

// Client is the core entry point of resty. It holds all configuration, the
// codec registries and the underlying *http.Client, creates requests via R
// and exposes per-method shorthands (Get, Post, ...).
//
// A Client MUST be created with New; the zero value is not usable (nil
// httpClient, nil codec registries).
//
// Concurrency model (11-api §1 A5): configuration is written during the
// construction phase and read-only at runtime. Chained setters and codec
// registration are not synchronized and MUST all complete before the first
// request is issued; afterwards any number of goroutines may share the same
// Client and the hot path reads configuration without locking (12-perf
// §4.3). A setter outside the hook spec §6.5.5 freeze table is undefined
// once the freeze is in force: the table governs its listed entries only,
// and A5 requires ALL configuration — listed or not — to complete during
// construction. Close (added in M3-04) is the only runtime write, performed
// via the atomic closed flag.
//
// The field set is complete through M3-04: on top of the M2 additions (hook
// registries, retry behavior, transport decoration chain, build state and
// the deferred configuration error channel) it carries the observability
// configuration (metricsRecorder/slowHookThreshold, 00-dev-plan G-07/D-03)
// consumed by the engine from M3-05 on.
type Client struct {
	// Basic configuration.
	baseURL    string
	name       string
	debug      bool
	httpClient *http.Client
	logger     logr.Logger

	// Client-level defaults applied to every request. Lazily initialized
	// (nil until the first Set* call, 12-perf §2.1) and merged at execute
	// time with request-level values winning (mergeHeaders dst-wins, T-97).
	headers     http.Header
	queryParams url.Values
	cookies     []*http.Cookie

	// Three-layer timeouts (11-api §8.4): totalTimeout wraps the whole
	// logical request including all retries, requestTimeout bounds a single
	// attempt, retryTimeout caps a single backoff wait. Zero disables the
	// corresponding layer.
	totalTimeout   time.Duration
	requestTimeout time.Duration
	retryTimeout   time.Duration

	// retryCount is the number of retries after the first attempt
	// (0 = no retry). Requests may override it via (*Request).SetRetryCount.
	retryCount int

	// Retry behavior beyond the plain count (10-arch §4.1, M2-01).
	// retryConditions holds the HK-004 predicates that OR-reduce to the
	// retry decision; backoffFunc computes the wait before each retry (nil
	// selects DefaultBackoff when retries run, retry.go);
	// retryConditionExhaustive is the escape hatch of hook spec §6.4.2a:
	// false (default) allows OR early-exit after the first true condition,
	// true forces every condition to be evaluated before the OR aggregate.
	retryConditions          []RetryConditionFunc
	backoffFunc              BackoffFunc
	retryConditionExhaustive bool

	// Default-backoff parameters (15-eco §2.2/§2.5, M2-08): SetRetryWaitTime
	// and SetRetryMaxWaitTime compose backoffFunc as JitterBackoff(wait, max,
	// defaultRetryJitterRatio) — the DefaultBackoff strategy parameterized by
	// the two setters. A zero value selects the library default of the
	// corresponding parameter (retry.NewConfig alignment: 500ms / 30s).
	retryWaitTime    time.Duration
	retryMaxWaitTime time.Duration

	// Hook registries, Layer 1 (business semantics, 10-arch §4.1). All
	// slices stay nil until the first registration (M2-05 client_hook.go)
	// and are dispatched by the hook engine (M2-03) via segmented iteration
	// over the client- and request-level slices — never copied per request.
	onBeforeRequest []RequestHook     // HK-001: per attempt, before the request is sent
	onRequestBuilt  []RawRequestHook  // HK-010: per attempt, after *http.Request is built
	onAfterResponse []ResponseHook    // HK-002: after body buffering, before decode
	onError         []ErrorHook       // HK-003: once, on final failure
	onRetry         []RetryHook       // HK-005: after backoff, before the next attempt
	onPanic         []PanicHook       // HK-006: on recovered hook/middleware panic
	onAfterDecode   []AfterDecodeHook // HK-011: after decode, before returning resp

	// Transport decoration chain, Layer 2 (HK-007, 10-arch §4.6): wrappers
	// compose as W1(W2(W3(base))) and are frozen into httpClient.Transport
	// when buildTransport runs (M2-06 client_transport.go Build).
	transportWrappers []TransportWrapper

	// baseTransport is the UNDECORATED base RoundTripper the HK-007 chain is
	// built on top of (P0-1 fix). It is captured by SetTransport /
	// SetHTTPClient / SetTLSClientConfig and NEVER rewritten by Build, so it
	// stays the pristine base even after httpClient.Transport holds the frozen
	// decorated chain. buildTransport reads this field (not the possibly
	// decorated httpClient.Transport) as the chain base, and Clone copies it
	// onto the clone's own *http.Client — that is what stops a clone's implicit
	// Build from re-decorating the parent's already-frozen chain (double
	// wrapping + the parent's shared-write data race). New seeds it with a
	// private clone of http.DefaultTransport (P2-11); nil means "no explicit
	// base" (the global was replaced by a non-*http.Transport wrapper, or a
	// setter cleared it): buildTransport then falls back to
	// httpClient.Transport (for the direct-field-injection test path) and
	// finally to http.DefaultTransport. Construction-phase write only (A5);
	// read by buildTransport and Clone.
	baseTransport http.RoundTripper

	// ownsBaseTransport records that baseTransport is a PRIVATE clone of
	// http.DefaultTransport created by resty itself — New (the default base,
	// P2-11 / hook spec CFG-002 "调优克隆"), the SetTLSClientConfig nil
	// branch or its DefaultTransport-identity branch (F-B3). While set,
	// Close additionally sweeps this clone's idle connections directly: the
	// clone may be unreachable through the transport delegation — an unbuilt
	// client still carries a nil httpClient.Transport (Close then skips the
	// delegation entirely, F-B2: the stdlib fallback to the GLOBAL
	// DefaultTransport is never used), and a built HK-007 chain whose
	// outermost wrapper does not implement CloseIdleConnections swallows the
	// delegation. A user-injected transport (SetTransport/SetHTTPClient)
	// clears the flag: its lifecycle belongs to the caller (11-api §2.5), so
	// Close MUST NOT claim ownership of it. Construction-phase write only
	// (A5); read by Close. The clone itself is what isolates this client's
	// connection pool from every other in-process user of the global
	// DefaultTransport — Close can never close their idle connections
	// (15-eco §4.1, spec-review P2-11).
	ownsBaseTransport bool

	// Build state (M2-06, 12-perf §4.3): buildOnce makes Build idempotent —
	// the decorated transport chain is computed and installed exactly once,
	// even when concurrent first requests trigger the implicit build (T-85,
	// T-102). built records that the freeze happened, so registrations
	// afterwards are rejected (T-86 negative assertion; A5:
	// Hook/Codec/TransportWrapper registration is construction-phase only).
	// Both fields are written inside buildOnce.Do and read by registration
	// setters, which per A5 never race the first request.
	buildOnce sync.Once
	built     bool

	// transportMu guards the ONE runtime write of httpClient.Transport —
	// Build's frozen-chain installation — against Close's concurrent read
	// (F-B1: the -race-proven Close ∥ first-implicit-Build race). The hot
	// path never takes it: execute dispatches through httpClient.Do, whose
	// lock-free Transport read happens-after the installation via buildOnce
	// (sync.Once happens-before), so only the cold Build/Close pair is
	// serialized. Close reads the field itself under this lock instead of
	// delegating to stdlib httpClient.CloseIdleConnections — the stdlib call
	// reads the same field WITHOUT synchronization and, on a nil Transport,
	// falls back to sweeping the GLOBAL http.DefaultTransport pool (F-B2,
	// breaking New()'s "Close can never touch the global transport"
	// invariant, P2-11).
	transportMu sync.Mutex

	// Deferred configuration error channel (hook spec §6.1.3/§6.5.5, T-17,
	// M2-08): a registration rejected after the Build freeze (WrapTransport
	// on a frozen chain) records the failure here via recordDeferredError;
	// Build returns it and every subsequent execution short-circuits with it
	// ("the next Do() returns the recorded error"). The error is sticky —
	// never consumed or cleared — because a frozen chain cannot be repaired
	// (§6.4.4: the caller MUST derive a new Client via Clone) and because
	// the execute path stays a pure reader of client state (A5: no runtime
	// writes, no locks). Written on the (misuse) registration path, read by
	// Build/execute; Clone deliberately does not inherit it.
	err error

	// Codec registries keyed by canonical lowercase MIME type (11-api §6,
	// CFG-004). Written at construction time via SetEncoder/SetDecoder and
	// read-only at runtime (A5: lock-free lookups).
	encoders map[string]Encoder
	decoders map[string]Decoder

	// Behavior control.
	reverseResponseHooks bool
	errorOnNon2xx        bool
	requestBodyLimit     int64
	responseBodyLimit    int64
	allowHostOverride    bool

	// Observability (M3-04, 13-obs §1/§3, CFG-001). metricsRecorder
	// receives the per-request metric events; nil (default) disables
	// metrics entirely — every recording site nil-checks the recorder
	// first, so the disabled path stays zero-overhead (13-obs design
	// principle 1). Written by SetMetricsRecorder during the construction
	// phase and read-only at runtime (A5).
	metricsRecorder MetricsRecorder

	// slowHookThreshold bounds a single hook dispatch (11-api §2.2 escape
	// switch): when positive, the hook engine times each dispatch — the
	// only place time.Now() is allowed on the dispatch path (12-perf §4.3)
	// — and warns through the logger when a hook exceeds the threshold.
	// 0 (default) disables the slow-hook warning and its timing cost.
	slowHookThreshold time.Duration

	// Lifecycle: written by Close via atomic CAS and checked by the engine
	// on every request; requests issued after Close fail fast with
	// ErrClientClosed (11-api §2.5). The atomic flag makes Close safe to
	// call concurrently with in-flight requests (T-117).
	closed atomic.Bool
}

// New creates a *Client with the default configuration (10-arch §4.1):
//
//   - httpClient: a fresh &http.Client{}
//   - baseTransport: a private clone of http.DefaultTransport (P2-11, hook
//     spec CFG-002 "调优克隆") so every client owns its connection pool and
//     Close can never touch the global transport shared with other in-process
//     users; if the global was replaced by a non-*http.Transport wrapper
//     (APM-style instrumentation) the clone is skipped and buildTransport
//     falls back to http.DefaultTransport (10-arch §4.6)
//   - logger: logr.Discard() (zero-overhead no-op logging)
//   - reverseResponseHooks: true (post-hooks run in reverse order)
//   - retryCount: 0 (no retry)
//   - allowHostOverride: true (hook spec §7.1: hooks MAY rewrite the request
//     host by default; SetAllowHostOverride(false) opts into the SSRF
//     re-check gate — D-37)
//   - encoders/decoders: the built-in JSON codec registered for
//     "application/json" (CFG-004)
//
// Every other field is zero: no base URL, no timeouts (all three layers
// unbounded), no body limits, errorOnNon2xx disabled. Per A7 setters and New
// never fail; configuration validation is deferred to the execute path.
func New() *Client {
	c := &Client{
		httpClient:           &http.Client{},
		logger:               logr.Discard(),
		reverseResponseHooks: true,
		retryCount:           0,
		allowHostOverride:    true,
		encoders:             make(map[string]Encoder, 2),
		decoders:             make(map[string]Decoder, 2),
	}
	// P2-11 (spec-review): the default chain base is resty's OWN clone of
	// http.DefaultTransport, never the global itself — the client's pooled
	// connections stay isolated and Close's idle sweep cannot affect other
	// DefaultTransport users in the process. The comma-ok assertion tolerates
	// APM-style replacements of the global (P2-1): baseTransport then stays
	// nil and buildTransport falls back to http.DefaultTransport. The clone
	// is a one-time construction-phase cost; the request hot path is
	// unaffected (G-08: B1/B3/B6 budgets measured with the clone in place).
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		c.baseTransport = dt.Clone()
		c.ownsBaseTransport = true
	}
	// Built-in JSON codec (CFG-004; the only built-in registration, see
	// 10-arch §4.5: form/multipart bypass the registry).
	c.encoders["application/json"] = jsonEncoder{}
	c.decoders["application/json"] = jsonDecoder{}
	return c
}

// SetBaseURL sets the base URL prepended to relative request URLs (T-95:
// "http://x.com/api" + "/users" -> "http://x.com/api/users"). Absolute
// request URLs bypass the base URL entirely (T-96). See buildURL for the
// join semantics.
func (c *Client) SetBaseURL(url string) *Client {
	c.baseURL = url
	return c
}

// SetName sets the logical name of the client. The engine injects it into
// every request context; it is readable via ClientNameFromContext and
// intended for logging and tracing (11-api §2.2/§8.2).
func (c *Client) SetName(name string) *Client {
	c.name = name
	return c
}

// SetHeader sets a client-level default header, replacing any value
// previously set for the same key on this client. Request-level headers take
// precedence: the engine merges client defaults only for keys the request
// did not set (dst-wins merge, T-97). The header map is lazily initialized
// on first use (12-perf §2.1).
func (c *Client) SetHeader(key, value string) *Client {
	if c.headers == nil {
		c.headers = make(http.Header, 4)
	}
	c.headers.Set(key, value)
	return c
}

// SetHeaders sets multiple client-level default headers at once, replacing
// the value of each given key. Merge semantics match SetHeader.
func (c *Client) SetHeaders(headers map[string]string) *Client {
	if c.headers == nil {
		c.headers = make(http.Header, len(headers))
	}
	for k, v := range headers {
		c.headers.Set(k, v)
	}
	return c
}

// SetQueryParam sets a client-level default query parameter, replacing any
// value previously set for the same key. It is applied to every request
// unless the request sets the same key itself. The url.Values map is lazily
// initialized on first use (12-perf §2.1).
func (c *Client) SetQueryParam(key, value string) *Client {
	if c.queryParams == nil {
		c.queryParams = make(url.Values, 4)
	}
	c.queryParams.Set(key, value)
	return c
}

// SetQueryParams sets multiple client-level default query parameters at
// once, replacing the value of each given key.
func (c *Client) SetQueryParams(params map[string]string) *Client {
	if c.queryParams == nil {
		c.queryParams = make(url.Values, len(params))
	}
	for k, v := range params {
		c.queryParams.Set(k, v)
	}
	return c
}

// SetCookie appends a client-level default cookie sent with every request.
// The cookie slice is lazily allocated by append on first use.
func (c *Client) SetCookie(cookie *http.Cookie) *Client {
	c.cookies = append(c.cookies, cookie)
	return c
}

// SetCookies appends multiple client-level default cookies sent with every
// request.
func (c *Client) SetCookies(cookies []*http.Cookie) *Client {
	c.cookies = append(c.cookies, cookies...)
	return c
}

// SetDebug toggles the client-level debug flag. In M1 this only stores the
// flag; request/response dump and curl output are wired in M3
// (request_debug.go). Requests may override it via (*Request).SetDebug.
func (c *Client) SetDebug(enabled bool) *Client {
	c.debug = enabled
	return c
}

// SetErrorOnNon2xx controls whether a non-2xx response produces a non-nil
// error from the execute methods. Default false: non-2xx responses are
// returned with err == nil and callers check resp.IsError() (T-99). When
// true the engine returns an error for non-2xx responses (T-98) and
// additionally triggers HK-003 OnError hooks (wired in M2).
func (c *Client) SetErrorOnNon2xx(enabled bool) *Client {
	c.errorOnNon2xx = enabled
	return c
}

// SetAllowHostOverride controls whether hooks are allowed to rewrite the
// request host (SSRF guard, hook spec §7.1, 11-api §2.2). Default true (D-37,
// hook spec §7.1 "默认 true"): hook rewrites of the wire URL host are
// honored. Setting false arms the SSRF re-check gate: the engine MUST verify
// after HK-010 (and before RoundTrip) that the final host did not deviate
// from the original target, short-circuiting with an error + logr.Error when
// it did (§7.1, §5.1.2 step 9, T-31/T-46).
func (c *Client) SetAllowHostOverride(allow bool) *Client {
	c.allowHostOverride = allow
	return c
}

// SetRequestBodyLimit caps the size of the encoded request body in bytes.
// When the limit is exceeded the engine short-circuits with an error before
// the request is sent (T-100). 0 means no limit (default).
func (c *Client) SetRequestBodyLimit(n int64) *Client {
	c.requestBodyLimit = n
	return c
}

// SetResponseBodyLimit caps how many response body bytes the engine buffers.
// Longer bodies are truncated (T-101). 0 means no limit (default).
func (c *Client) SetResponseBodyLimit(n int64) *Client {
	c.responseBodyLimit = n
	return c
}

// SetTimeout sets the per-attempt request timeout (the requestTimeout layer
// of 11-api §8.4). Every attempt runs under a fresh child context bounded by
// this duration (wired by the engine via withAttemptTimeout, C-03). 0 means
// no timeout (default). After the freeze the call is rejected on the deferred
// error channel and does NOT take effect — SetTimeout is a CFG-002 member
// (hook spec §6.5.5 MUST NOT silently ignore; P1-3).
func (c *Client) SetTimeout(d time.Duration) *Client {
	if c.rejectFrozenSetter("SetTimeout", frozenReasonConfig) {
		return c
	}
	c.requestTimeout = d
	return c
}

// SetTotalTimeout sets the timeout wrapping the whole logical request,
// including all retry attempts and backoff waits (11-api §8.4). On expiry
// all subsequent attempts fail through cascading context cancellation. 0
// means no timeout (default). After the freeze the call is rejected on the
// deferred error channel and does NOT take effect (hook spec §6.5.5
// construction-phase contract, P1-3).
func (c *Client) SetTotalTimeout(d time.Duration) *Client {
	if c.rejectFrozenSetter("SetTotalTimeout", frozenReasonConfig) {
		return c
	}
	c.totalTimeout = d
	return c
}

// SetRetryTimeout caps a single backoff wait between retry attempts,
// preventing unbounded exponential growth (11-api §8.4). 0 means no cap
// (default). After the freeze the call is rejected on the deferred error
// channel and does NOT take effect (hook spec §6.5.5 construction-phase
// contract, P1-3).
func (c *Client) SetRetryTimeout(d time.Duration) *Client {
	if c.rejectFrozenSetter("SetRetryTimeout", frozenReasonConfig) {
		return c
	}
	c.retryTimeout = d
	return c
}

// SetRetryCount sets the number of retries after the first attempt
// (15-eco §2.2: aligned with retry.Config.WithAttempts — n excludes the
// first request, so SetRetryCount(3) issues at most 4 requests). 0 disables
// retries (default); a negative count is normalized to 0 by the retry loop
// (T-72: never loop forever). Retries only actually run when at least one
// HK-004 retry condition is registered — the count is the budget, the
// conditions are the trigger.
func (c *Client) SetRetryCount(n int) *Client {
	c.retryCount = n
	return c
}

// SetRetryWaitTime sets the base backoff interval of the default retry
// backoff (15-eco §2.2: aligned with retry.Config.WithInitDelay; §2.5
// example). It composes the client backoffFunc as JitterBackoff(waitTime,
// maxWaitTime, defaultRetryJitterRatio) — the DefaultBackoff strategy
// parameterized by the two wait setters — so calling it replaces any
// previously installed backoff function, including one set via
// SetBackoffFunc (last setter wins). d <= 0 selects the 500ms library
// default (retry.NewConfig alignment). The server's Retry-After hint and
// the retryTimeout wait cap are applied by the retry loop on top of the
// computed backoff (15-eco §2.3, T-159) and are unaffected by this setter.
func (c *Client) SetRetryWaitTime(d time.Duration) *Client {
	c.retryWaitTime = d
	c.composeWaitTimeBackoff()
	return c
}

// SetRetryMaxWaitTime sets the upper bound of the default retry backoff
// (15-eco §2.5 example: "退避上限"). Semantics mirror SetRetryWaitTime: the
// two wait setters compose backoffFunc as JitterBackoff(waitTime, maxWaitTime,
// defaultRetryJitterRatio), replacing any previously installed backoff
// function (last setter wins). d <= 0 selects the 30s library default
// (retry.NewConfig alignment).
func (c *Client) SetRetryMaxWaitTime(d time.Duration) *Client {
	c.retryMaxWaitTime = d
	c.composeWaitTimeBackoff()
	return c
}

// SetBackoffFunc installs a custom backoff strategy computing the wait
// before each retry (contract C-07, 15-eco §2.3; the FixedBackoff /
// ExponentialBackoff / JitterBackoff / DefaultBackoff constructors provide
// the built-in strategies). Passing nil restores the built-in resolution —
// DefaultBackoff() when the retry loop runs — and drops any parameters
// configured via SetRetryWaitTime / SetRetryMaxWaitTime. The Retry-After
// preference (max(retryAfter, backoff)) and the retryTimeout wait cap are
// applied by the retry loop on top of fn (15-eco §2.3, T-159).
func (c *Client) SetBackoffFunc(fn BackoffFunc) *Client {
	c.backoffFunc = fn
	return c
}

// Default-backoff composition parameters (15-eco §2.2/§2.3): the values
// DefaultBackoff() hardcodes, exposed here so SetRetryWaitTime /
// SetRetryMaxWaitTime can parameterize the same jitter strategy.
const (
	defaultRetryWaitTime    = 500 * time.Millisecond
	defaultRetryMaxWaitTime = 30 * time.Second
	defaultRetryJitterRatio = 3.0
)

// composeWaitTimeBackoff installs the jitter backoff built from the current
// retryWaitTime/retryMaxWaitTime parameters (zero values select the library
// defaults). Called by the two wait setters; construction-phase only, like
// every setter (A5).
func (c *Client) composeWaitTimeBackoff() {
	wait := c.retryWaitTime
	if wait <= 0 {
		wait = defaultRetryWaitTime
	}
	maxWait := c.retryMaxWaitTime
	if maxWait <= 0 {
		maxWait = defaultRetryMaxWaitTime
	}
	c.backoffFunc = JitterBackoff(wait, maxWait, defaultRetryJitterRatio)
}

// SetReverseResponseHooks controls the dispatch order of the post-hooks
// HK-002 OnAfterResponse and HK-011 OnAfterDecode (11-api §2.2, 10-arch
// §8.3, hook spec §6.4.2a escape switch): true (default) runs them in
// reverse registration order — onion symmetry with the forward pre-hooks —
// and false switches to the forward registration order. The switch is
// construction-phase only: after the freeze the call is rejected on the
// deferred error channel and does NOT take effect (hook spec §6.4.2a "固化后
// 只读", P1-3).
func (c *Client) SetReverseResponseHooks(reverse bool) *Client {
	if c.rejectFrozenSetter("SetReverseResponseHooks", frozenReasonConfig) {
		return c
	}
	c.reverseResponseHooks = reverse
	return c
}

// SetRetryConditionExhaustive controls the HK-004 evaluation mode (11-api
// §2.2, hook spec §6.4.2a escape switch): false (default) OR-reduces the
// registered retry conditions with early-exit after the first true result;
// true forces every condition to be evaluated before the OR aggregate (full
// observability for conditions with side-effect-free reporting, at the cost
// of the extra evaluations). The switch is construction-phase only: after the
// freeze the call is rejected on the deferred error channel and does NOT take
// effect (hook spec §6.4.2a "固化后只读", P1-3).
func (c *Client) SetRetryConditionExhaustive(exhaustive bool) *Client {
	if c.rejectFrozenSetter("SetRetryConditionExhaustive", frozenReasonConfig) {
		return c
	}
	c.retryConditionExhaustive = exhaustive
	return c
}

// SetLogger injects the structured logger every resty log line flows
// through (CFG-003, 13-obs §2.1). The New default is logr.Discard(), so
// logging is zero-overhead until a real logger is injected; logr's
// zero-value Logger (nil sink) is equally safe — all logging call sites
// no-op on it (13-obs §2.1 zero-value safety). Per A7 the setter never
// validates: like every configuration setter it belongs to the
// construction phase (A5) and simply stores the value. After the freeze the
// call is rejected on the deferred error channel and does NOT take effect
// (hook spec §6.6 applies the §6.5.5 freeze contract to CFG-003, P1-3).
func (c *Client) SetLogger(l logr.Logger) *Client {
	if c.rejectFrozenSetter("SetLogger", frozenReasonConfig) {
		return c
	}
	c.logger = l
	return c
}

// SetMetricsRecorder injects the metrics sink (CFG-001, 13-obs §1/§3.2);
// concrete implementations such as the restyprom recorder satisfy the
// zero-dependency MetricsRecorder interface. Passing nil — the default —
// disables metrics recording entirely: every recording site nil-checks
// the recorder before calling it, so the disabled path costs nothing
// (13-obs design principle 1). Implementations MUST be concurrency-safe:
// the engine invokes them from arbitrary request goroutines. After the
// freeze the call is rejected on the deferred error channel and does NOT
// take effect (hook spec §6.6 applies the §6.5.5 freeze contract to
// CFG-001, P1-3).
func (c *Client) SetMetricsRecorder(r MetricsRecorder) *Client {
	if c.rejectFrozenSetter("SetMetricsRecorder", frozenReasonConfig) {
		return c
	}
	c.metricsRecorder = r
	return c
}

// SetSlowHookThreshold sets the duration above which a single hook
// dispatch is reported as slow through the logger (11-api §2.2 behavior
// escape switch). 0 — the default — disables the slow-hook warning; only
// while the threshold is positive does the hook engine pay the time.Now()
// timing cost on the dispatch path (12-perf §4.3). Per A7 the setter never
// validates; the value is consumed as-is by the engine's threshold check.
// The switch is construction-phase only: after the freeze the call is
// rejected on the deferred error channel and does NOT take effect (hook
// spec §6.4.2a "固化后只读", ERC3 F-3).
func (c *Client) SetSlowHookThreshold(d time.Duration) *Client {
	if c.rejectFrozenSetter("SetSlowHookThreshold", frozenReasonConfig) {
		return c
	}
	c.slowHookThreshold = d
	return c
}

// recordDeferredError stores err on the client's deferred configuration
// error channel and emits the logr.Error line required by hook spec §6.1.3
// (post-freeze registration: record c.err + Error log; the next Do() returns
// it). The first recorded error wins — later misconfigurations are logged
// but do not replace it, so the surfaced error stays stable. Cold path only
// (registration-time misuse); never called from the request hot path.
func (c *Client) recordDeferredError(err error) {
	c.logger.Error(err, "resty: configuration rejected after Build")
	if c.err == nil {
		c.err = err
	}
}

// R creates a new *Request bound to this client, inheriting all of its
// configuration. It performs exactly one allocation — the Request struct
// itself; every map and slice inside the Request is lazily initialized on
// first use (G-08, 12-perf §2.1/§6.1 rule 1).
//
// A *Request is single-use: it MUST NOT be used concurrently and MUST NOT be
// pooled (12-perf §2.3, CVE-2023-45286).
func (c *Client) R() *Request {
	return &Request{client: c}
}

// Get issues a GET request to url and returns the response. It is the
// shorthand for c.R() followed by (*Request).Get (11-api §2.6; no ctx
// parameter — pass a context via (*Request).SetContext on c.R() instead). A
// relative url is resolved against the client base URL. Error semantics
// follow the engine contract C-01: engine-level failures (transport, codec,
// hook short-circuit) return a non-nil error; non-2xx responses only return
// an error when SetErrorOnNon2xx is enabled.
func (c *Client) Get(url string) (*Response, error) {
	return c.R().execute(http.MethodGet, url)
}

// Post issues a POST request to url. Semantics match Get; to attach a body
// or decode a result, build the request explicitly via c.R().
func (c *Client) Post(url string) (*Response, error) {
	return c.R().execute(http.MethodPost, url)
}

// Put issues a PUT request to url. Semantics match Get.
func (c *Client) Put(url string) (*Response, error) {
	return c.R().execute(http.MethodPut, url)
}

// Patch issues a PATCH request to url. Semantics match Get.
func (c *Client) Patch(url string) (*Response, error) {
	return c.R().execute(http.MethodPatch, url)
}

// Delete issues a DELETE request to url. Semantics match Get.
func (c *Client) Delete(url string) (*Response, error) {
	return c.R().execute(http.MethodDelete, url)
}

// Head issues a HEAD request to url. Semantics match Get.
func (c *Client) Head(url string) (*Response, error) {
	return c.R().execute(http.MethodHead, url)
}

// Options issues an OPTIONS request to url. Semantics match Get.
func (c *Client) Options(url string) (*Response, error) {
	return c.R().execute(http.MethodOptions, url)
}

// Close releases the resources held by the underlying *http.Client: it
// closes the idle keep-alive connections so their resident per-connection
// goroutines can exit (11-api §2.5, 15-eco §4.1; every persistent
// connection derives two of them, R3 §3.1.2). It matches the gs
// graceful-shutdown handler signature func() — no error, no context,
// non-blocking — and is intended for sig.RegisterCancelHandles(client.Close)
// (15-eco §4.3).
//
// Semantics:
//
//   - Idempotent: the atomic CAS guarantees the release body runs exactly
//     once; every later call returns immediately and MUST NOT panic
//     (T-113).
//   - Requests issued after Close fail fast with ErrClientClosed, checked
//     at the execute entry (11-api §2.5, T-114).
//   - In-flight requests are NOT interrupted by Close; cancelling them is
//     the job of their context (15-eco §4.1: graceful shutdown propagates
//     gs.GetStopContext() through Request.SetContext, not through Close).
//   - Safe to call concurrently with requests (T-117): the closed flag is
//     atomic, and httpClient.Transport — the only field Close reads that
//     carries a runtime write (Build's frozen-chain installation) — is read
//     under transportMu (F-B1); logger and name stay read-only after the
//     construction phase (A5).
//
// MUST NOT release anything beyond idle connections (15-eco §4.1,
// P7/T-116): when the *http.Client was injected via SetHTTPClient its
// lifecycle belongs to the caller — Close never closes that client
// wholesale, never nils its Transport and never touches any of its other
// fields; the only lifecycle operation on it is a single
// CloseIdleConnections delegation to its Transport, read under transportMu,
// which returns immediately without waiting for in-flight requests. The
// stdlib client-level delegation (httpClient.CloseIdleConnections) is
// deliberately NOT used: it reads the Transport WITHOUT synchronization —
// racing Build's installation (F-B1) — and on a nil Transport falls back to
// sweeping the GLOBAL http.DefaultTransport pool (F-B2), violating New()'s
// "Close can never touch the global transport" invariant (P2-11). An unbuilt
// client carries a nil Transport and has dispatched zero requests, so its
// private pool holds zero connections and Close skips the delegation
// instead. When the chain base is resty's OWN DefaultTransport clone (P2-11,
// ownsBaseTransport) its idle connections are swept directly as well: the
// delegation can miss them — a nil Transport on an unbuilt client skips it,
// and a built HK-007 chain whose outermost wrapper does not implement
// CloseIdleConnections swallows it. A user-injected transport is never
// swept twice: injection clears the ownership flag, keeping exactly one
// CloseIdleConnections delegation observable on it (T-116).
func (c *Client) Close() {
	if !c.closed.CompareAndSwap(false, true) {
		return // already closed: idempotent no-op (T-113)
	}
	// F-B1: serialize the transport read against Build's installation (the
	// field's only runtime write) via transportMu; the hot path never takes
	// the lock (httpClient.Do reads happen-after via buildOnce). F-B2: a nil
	// Transport — unbuilt, zero pooled connections — skips the delegation
	// instead of the stdlib fallback that would sweep the GLOBAL
	// DefaultTransport pool (P2-11).
	c.transportMu.Lock()
	rt := c.httpClient.Transport
	c.transportMu.Unlock()
	if rt != nil {
		// The same closeIdler interface check the stdlib delegation
		// performs, on the locked read: a chain whose outermost link does
		// not implement CloseIdleConnections swallows the call — the
		// owned-base sweep below still covers resty's own pool (P2-11).
		if ci, ok := rt.(interface{ CloseIdleConnections() }); ok {
			ci.CloseIdleConnections()
		}
	}
	if c.ownsBaseTransport {
		// P2-11: release the private pool even when the delegation above
		// could not reach it (nil or wrapper-hidden Transport). Idle-close
		// is idempotent, so a reachable pool tolerates the second sweep.
		if tr, ok := c.baseTransport.(*http.Transport); ok {
			tr.CloseIdleConnections()
		}
	}
	// Client shutdown is an operator-visible state change, logged at Info
	// V=0 (13-obs §2.2: "关键状态变化（Client 关闭、Transport 固化）").
	// The New default logr.Discard() makes this a no-op.
	c.logger.Info("client closed", "client_name", c.name)
}
