package resty

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"time"
)

// Request represents the construction of a single HTTP request. It is created
// via Client.R(), configured through a chain of setters, and dispatched with
// Execute (10-arch §4.2).
//
// A *Request is single-use and NOT safe for concurrent use: each goroutine
// must build its own via Client.R().
//
// All map/slice sub-objects (header, queryParams, cookies, pathParams,
// files, multipartFields) are lazily initialized on first Set so that a GET
// with no header/query stays at zero extra allocations (12-perf §2.1).
type Request struct {
	client *Client // back-reference for reading Client-level config

	// HTTP parameters.
	method      string            // set by Execute(method, url); no setter in M1
	url         string            // set by Execute(method, url); no setter in M1
	header      http.Header       // lazily initialized, canonical keys (12-perf §2.1)
	queryParams url.Values        // lazily initialized (12-perf §2.1)
	cookies     []*http.Cookie    // lazily initialized; appended per SetCookie
	pathParams  map[string]string // lazily initialized; {name} template values

	// Body. Exactly one representation is populated by the body setters;
	// when files/multipartFields are non-empty the multipart representation
	// wins over all of them (request_multipart.go, M3-06).
	body       any       // raw body pending encoding
	bodyBytes  []byte    // encoded bytes (replayable across retries)
	bodyStream io.Reader // streaming body (non-replayable, disables retry)
	// isBodyStream flags the body as non-replayable: set by the stream body
	// setters and by the multipart setters (files/fields stream from one-shot
	// sources; the engine installs the pipe reader at build time, so the
	// field may be true while bodyStream is still nil). The retry loop's
	// ErrBodyStreamNoRetry short-circuit keys off it (12-perf §7.1).
	isBodyStream bool
	// autoContentType holds the automatic Content-Type value a body setter
	// selected (SetJSONBody / SetFormData*) and DEFERS it from the header
	// map: the value is applied to the wire request's header at build time
	// — between the request- and client-level merges (middleware.go) — so
	// the setter path stays free of the make(http.Header) allocation (C2,
	// ERC3). Provenance (P2-6): a body setter installs a value only while
	// no explicit Content-Type is on record, and a later body setter
	// replaces a stale automatic one in place when the representation
	// switches (form→json keeps the declared type consistent with the
	// actual encoding); an explicit SetHeader/AddHeader/
	// SetHeaders("Content-Type", ...) drops the pending value so the user
	// choice always wins. encodeBody resolves the pending value at the
	// request level — after the explicit header, before the client
	// default — and the pending value survives across retry attempts so
	// every rebuilt wire request stays byte-identical (T-139).
	// Construction-phase state like every other Request field (A5).
	autoContentType string

	// Auth is expressed through the Authorization header (SetBasicAuth /
	// SetBearerAuthToken in request_auth.go); there is no dedicated field
	// (11-api §3.3).

	doNotParseResponse bool // streaming mode: engine neither buffers nor closes the body

	// Timeout and context.
	ctx            context.Context // request context: cancellation, deadline, trace
	requestTimeout time.Duration   // per-attempt timeout override (0 = use Client-level)

	// Decode targets.
	result any // decode target for a successful (2xx) response
	error_ any // decode target for a non-2xx response

	// File upload (M3-06, 10-arch §4.2, 11-api §3.2): the multipart/form-data
	// representation, populated exclusively by the setters in
	// request_multipart.go. Both slices stay nil until the first Set call
	// (12-perf §2.1: a non-multipart request pays zero allocations for them);
	// when non-empty the engine streams a multipart body that wins over every
	// other body representation, bypassing the Codec registry (roadmap §9.16:
	// form/multipart never route through the encoder lookup).
	files           []File           // file parts (SetFile/SetFileFromReader/SetFiles)
	multipartFields []MultipartField // custom per-part Content-Type sections (SetMultipartField)

	// Request-level hook slices (10-arch §4.2, M2-01): they extend the
	// client-level registries for this request only. The engine never copies
	// client slices into the request; it iterates the two segments (client
	// level and request level) in one pass, honoring registration order for
	// pre-hooks and the reverse order for post-hooks (hook spec §6.3.2).
	// All slices stay nil until the first registration (M2-05
	// request_hook.go); declaration only here, lazy init on registration.
	reqOnBeforeRequest []RequestHook        // HK-001 (request_hook.go OnBeforeRequest)
	reqOnRequestBuilt  []RawRequestHook     // HK-010 (request_hook.go OnRequestBuilt)
	reqOnAfterResponse []ResponseHook       // HK-002 (request_hook.go OnAfterResponse)
	reqOnError         []ErrorHook          // HK-003 (request_hook.go OnError)
	reqRetryConditions []RetryConditionFunc // HK-004 (request_hook.go AddRetryCondition)
	reqOnRetry         []RetryHook          // HK-005 (request_hook.go OnRetry)
	reqOnAfterDecode   []AfterDecodeHook    // HK-011 (request_hook.go OnAfterDecode)

	// Debug controls (00-dev-plan M3-02): consumed by request_debug.go —
	// SetDebug flips debug, EnableCurlOutput flips curlOutput.
	debug      bool // enable per-request debug logging (request_debug.go SetDebug)
	curlOutput bool // print the equivalent curl command (request_debug.go EnableCurlOutput)

	// Trace controls (M3-01, 13-obs §4): per-request httptrace collection.
	// enableTrace stays false unless (*Request).EnableTraceInfo flips it;
	// while false the engine never constructs a clientTrace, so the default
	// path keeps zero allocations (G-08). When enabled, the engine stores
	// the per-request collector in traceInfo and, after the attempt
	// completes, writes its snapshot into Response.traceInfo (M3-05,
	// middleware.go).
	enableTrace bool         // opt in to httptrace collection; set by EnableTraceInfo, consumed by the engine (middleware.go)
	traceInfo   *clientTrace // per-request trace collector; stamped by the attempt pipeline (middleware.go TraceInfo injection)

	retryCount *int // nil = inherit the Client-level retry count; resolved in retry.go (executeWithRetry)

	// Internal engine state.
	attempt    int           // current attempt number (1-based)
	rawRequest *http.Request // the built native request (exposed via HK-010)
}

// SetHeader sets a single request header, overwriting any existing value for
// key (11-api §3.1). The header map is lazily initialized on first use
// (12-perf §2.1). SetHeader performs no input validation (guardrail G-09).
// Setting Content-Type marks it as an explicit user choice: body setters no
// longer overwrite it afterwards (P2-6).
func (r *Request) SetHeader(key, value string) *Request {
	if r.header == nil {
		r.header = make(http.Header, 4)
	}
	r.header.Set(key, value)
	r.clearAutoContentType(key)
	return r
}

// SetHeaders sets multiple request headers from the given map, overwriting any
// existing values for the supplied keys (11-api §3.1). The header map is
// lazily initialized on first use (12-perf §2.1). A Content-Type entry marks
// the header as an explicit user choice (P2-6).
func (r *Request) SetHeaders(headers map[string]string) *Request {
	if r.header == nil {
		r.header = make(http.Header, len(headers))
	}
	for k, v := range headers {
		r.header.Set(k, v)
		r.clearAutoContentType(k)
	}
	return r
}

// AddHeader appends a value to the given header key, preserving any existing
// values (multi-value header), in contrast to SetHeader which overwrites them
// (11-api §3.1). The header map is lazily initialized on first use (12-perf
// §2.1). Adding a Content-Type value marks the header as an explicit user
// choice (P2-6).
func (r *Request) AddHeader(key, value string) *Request {
	if r.header == nil {
		r.header = make(http.Header, 4)
	}
	// C2: a pending automatic Content-Type is materialized before the
	// explicit append, so the multi-value sequence keeps the exact
	// ["<automatic>", "<user>"] form the eager (header-map-at-setter)
	// design produced; the provenance still flips to explicit below.
	if r.autoContentType != "" && http.CanonicalHeaderKey(key) == "Content-Type" {
		r.header.Set("Content-Type", r.autoContentType)
	}
	r.header.Add(key, value)
	r.clearAutoContentType(key)
	return r
}

// clearAutoContentType drops the pending automatic Content-Type value when
// key is the Content-Type header (compared in canonical form, so
// "content-type" counts as well): from an explicit user set/add on, the
// user value wins and the body setters (SetJSONBody / SetFormData*) no
// longer install an automatic one (P2-6). Keys other than Content-Type —
// and any call while no value is pending, the common case — cost nothing
// beyond the two scalar checks.
func (r *Request) clearAutoContentType(key string) {
	if r.autoContentType != "" && http.CanonicalHeaderKey(key) == "Content-Type" {
		r.autoContentType = ""
	}
}

// SetQueryParam sets a single URL query parameter, overwriting any existing
// value for key (11-api §3.1). The query map is lazily initialized on first
// use (12-perf §2.1).
func (r *Request) SetQueryParam(key, value string) *Request {
	if r.queryParams == nil {
		r.queryParams = make(url.Values, 4)
	}
	r.queryParams.Set(key, value)
	return r
}

// SetQueryParams sets multiple URL query parameters from the given map,
// overwriting any existing values for the supplied keys (11-api §3.1). The
// query map is lazily initialized on first use (12-perf §2.1).
func (r *Request) SetQueryParams(params map[string]string) *Request {
	if r.queryParams == nil {
		r.queryParams = make(url.Values, len(params))
	}
	for k, v := range params {
		r.queryParams.Set(k, v)
	}
	return r
}

// AddQueryParam appends a value to the given query parameter key, preserving
// any existing values for that key, in contrast to SetQueryParam which
// overwrites them (11-api §3.1). The query map is lazily initialized on first
// use (12-perf §2.1).
func (r *Request) AddQueryParam(key, value string) *Request {
	if r.queryParams == nil {
		r.queryParams = make(url.Values, 4)
	}
	r.queryParams.Add(key, value)
	return r
}

// SetPathParam sets a single path parameter used to replace the {key}
// placeholder in the request URL (11-api §3.1). The param map is lazily
// initialized on first use (12-perf §2.1).
func (r *Request) SetPathParam(key, value string) *Request {
	if r.pathParams == nil {
		r.pathParams = make(map[string]string)
	}
	r.pathParams[key] = value
	return r
}

// SetPathParams sets multiple path parameters from the given map, used to
// replace {name} placeholders in the request URL (11-api §3.1). The param map
// is lazily initialized on first use (12-perf §2.1).
func (r *Request) SetPathParams(params map[string]string) *Request {
	if r.pathParams == nil {
		r.pathParams = make(map[string]string, len(params))
	}
	for k, v := range params {
		r.pathParams[k] = v
	}
	return r
}

// SetCookie appends a single cookie to the request (11-api §3.1). The cookie
// slice is lazily initialized on first use (12-perf §2.1).
func (r *Request) SetCookie(cookie *http.Cookie) *Request {
	if r.cookies == nil {
		r.cookies = make([]*http.Cookie, 0, 2)
	}
	r.cookies = append(r.cookies, cookie)
	return r
}

// SetCookies appends all given cookies to the request (11-api §3.1). The
// cookie slice is lazily initialized on first use (12-perf §2.1).
func (r *Request) SetCookies(cookies []*http.Cookie) *Request {
	if r.cookies == nil {
		r.cookies = make([]*http.Cookie, 0, len(cookies))
	}
	r.cookies = append(r.cookies, cookies...)
	return r
}

// SetContext sets the request context, propagating cancellation, deadlines,
// and trace values (11-api §3.4).
func (r *Request) SetContext(ctx context.Context) *Request {
	r.ctx = ctx
	return r
}

// SetTimeout sets the per-attempt timeout for this request, overriding the
// Client-level requestTimeout. The engine realizes it via context.WithTimeout
// (11-api §3.4).
func (r *Request) SetTimeout(d time.Duration) *Request {
	r.requestTimeout = d
	return r
}

// SetRetryCount overrides the Client-level retry count for this request only
// (11-api §3.5): n is the number of retries after the first attempt, so
// SetRetryCount(3) issues at most 4 requests. A negative count is normalized
// to 0 by the retry loop (T-72: never loop forever). The count is the retry
// budget — retries still only run when an HK-004 condition asks for one
// (retry.go executeWithRetry resolves the override).
func (r *Request) SetRetryCount(n int) *Request {
	r.retryCount = &n
	return r
}

// SetResult sets the decode target for a successful (2xx) response; v is
// expected to be a non-nil pointer into which the engine decodes the response
// body (11-api §3.2).
func (r *Request) SetResult(v any) *Request {
	r.result = v
	return r
}

// SetError sets the decode target for a non-2xx response; v is expected to be
// a non-nil pointer into which the engine decodes the error body
// (11-api §3.2).
func (r *Request) SetError(v any) *Request {
	r.error_ = v
	return r
}

// EnableTraceInfo opts this request into net/http/httptrace collection
// (11-api §3.8, 13-obs §4.2). Tracing is off by default so the standard
// request path stays allocation-free; enabling it costs exactly one extra
// allocation per request — the per-request clientTrace collector the engine
// injects into the request context (G-08, 13-obs §4.2).
//
// Once the attempt completes, the engine snapshots the timing breakdown
// onto the Response, readable via (*Response).TraceInfo; on retried
// requests the snapshot reflects the final attempt (13-obs §4.2).
func (r *Request) EnableTraceInfo() *Request {
	r.enableTrace = true
	return r
}

// ---------------------------------------------------------------------------
// Read-only view getters (hook spec §4.2.2)
//
// These getters expose the *Request state to hooks (HK-001~HK-005) and to
// callers, complementing the write-side setters above. Names and return types
// follow the §4.2.2 matrix verbatim (G-06: the matrix is the contract); no
// method outside the matrix is added (G-09 — GetUserData/SetUserData were
// trimmed as v2 MAYBE). The map getters return the live request-owned
// collection as a read-only view (not a copy), keeping the populated case
// allocation-free (G-08) and matching the A4 contract (*Response).Header and
// (*Response).Bytes already establish: callers and hooks MUST NOT mutate the
// returned collection — use the setters instead. All getters are nil-safe: a
// nil *Request yields the zero value instead of panicking, mirroring the
// defensive Response getters (A2).
// ---------------------------------------------------------------------------

// Context returns the request context (hook spec §4.2.2, 11-api §3.4): the
// context installed via SetContext, falling back to context.Background when
// none was set so hooks always receive a usable non-nil context.
//
// This is the request's OWN context, distinct from the enriched ctx passed as
// a hook's first argument (which additionally carries the request ID, attempt
// number and logger per hook spec §4.2.1). Per the §4.2.1 convention hooks
// SHOULD read cross-cutting values from the ctx argument and business data
// from the *Request getters. Context returns context.Background() for a nil
// *Request.
func (r *Request) Context() context.Context {
	if r == nil || r.ctx == nil {
		return context.Background()
	}
	return r.ctx
}

// Method returns the HTTP method to be dispatched (e.g. "GET", "POST"), set by
// Execute/Get/Post at the engine entry (hook spec §4.2.2). It returns "" for a
// nil *Request or before the request has been dispatched.
func (r *Request) Method() string {
	if r == nil {
		return ""
	}
	return r.method
}

// URL returns the request URL string passed to Execute/Get/Post (hook spec
// §4.2.2). It is the resty-level URL as configured; a relative form is resolved
// against the client base URL by the engine at build time, and the fully built
// wire URL is available via RawRequest().URL once the request is built. It
// returns "" for a nil *Request or before dispatch.
func (r *Request) URL() string {
	if r == nil {
		return ""
	}
	return r.url
}

// Header returns the request headers as a read-only view (hook spec §4.2.2).
// The returned http.Header is the live request-owned map, NOT a copy: callers
// and hooks MUST NOT modify it (A4) and should use SetHeader/AddHeader instead.
// When no header has been set a non-nil empty http.Header is returned so
// lookups stay safe, mirroring (*Response).Header; the request's own map is
// lazily initialized so this getter never mutates the request. Returns a
// non-nil empty header for a nil *Request as well.
func (r *Request) Header() http.Header {
	if r == nil || r.header == nil {
		return make(http.Header)
	}
	return r.header
}

// Body returns the encoded request body bytes (hook spec §4.2.2): the
// representation produced by the engine's encode stage (HK-008), which runs at
// the very start of every attempt, so the payload is already available when
// HK-001 fires (UC-01 signature-over-body). The slice is a read-only view
// owned by the request — callers and hooks MUST NOT modify it (A4). It returns
// nil when the request carries no body, before the encode stage has run, or for
// streaming/multipart bodies whose bytes are never materialized into a buffer
// (they are sent from one-shot sources), and for a nil *Request.
func (r *Request) Body() []byte {
	if r == nil {
		return nil
	}
	return r.bodyBytes
}

// QueryParams returns the URL query parameters as a read-only view (hook spec
// §4.2.2). The returned url.Values is the live request-owned map, NOT a copy:
// callers and hooks MUST NOT modify it (A4) and should use
// SetQueryParam/AddQueryParam instead. When no query parameter has been set a
// non-nil empty url.Values is returned so lookups stay safe, mirroring Header;
// the request's own map is lazily initialized so this getter never mutates the
// request. Returns a non-nil empty url.Values for a nil *Request as well.
func (r *Request) QueryParams() url.Values {
	if r == nil || r.queryParams == nil {
		return make(url.Values)
	}
	return r.queryParams
}

// RawRequest returns the built native *http.Request (hook spec §4.2.2). It is
// nil until the engine builds the wire request — which happens AFTER HK-001
// OnBeforeRequest (so HK-001 observes nil) and before HK-010 — and stays
// non-nil for HK-010/HK-002/HK-003/HK-004/HK-005 within the same attempt. The
// engine resets it to nil at the start of each attempt, so on a retried request
// it reflects the current attempt's wire request. The value is read-only (A4):
// hooks needing to mutate the wire form MUST do so through HK-010
// OnRequestBuilt. Returns nil for a nil *Request.
func (r *Request) RawRequest() *http.Request {
	if r == nil {
		return nil
	}
	return r.rawRequest
}

// Attempt returns the current 1-based attempt number (hook spec §4.2.2): the
// first attempt is 1, the first retry is 2, and so on — aligned with the
// OnRetry (HK-005) attempt argument and with AttemptFromContext. It returns 0
// before the engine has entered the attempt loop and for a nil *Request.
func (r *Request) Attempt() int {
	if r == nil {
		return 0
	}
	return r.attempt
}
