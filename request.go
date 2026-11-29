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
func (r *Request) SetHeader(key, value string) *Request {
	if r.header == nil {
		r.header = make(http.Header, 4)
	}
	r.header.Set(key, value)
	return r
}

// SetHeaders sets multiple request headers from the given map, overwriting any
// existing values for the supplied keys (11-api §3.1). The header map is
// lazily initialized on first use (12-perf §2.1).
func (r *Request) SetHeaders(headers map[string]string) *Request {
	if r.header == nil {
		r.header = make(http.Header, len(headers))
	}
	for k, v := range headers {
		r.header.Set(k, v)
	}
	return r
}

// AddHeader appends a value to the given header key, preserving any existing
// values (multi-value header), in contrast to SetHeader which overwrites them
// (11-api §3.1). The header map is lazily initialized on first use (12-perf
// §2.1).
func (r *Request) AddHeader(key, value string) *Request {
	if r.header == nil {
		r.header = make(http.Header, 4)
	}
	r.header.Add(key, value)
	return r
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
