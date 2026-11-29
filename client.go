package resty

import (
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
)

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
// §4.3). Close (added in M3-04) is the only runtime write, performed via the
// atomic closed flag.
//
// This is the M1 field set (00-dev-plan G-07/D-03): fields whose types are
// defined in later milestones are added there — hook registries and retry
// function fields in M2-01, metricsRecorder/slowHookThreshold in M3-04.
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

	// Lifecycle: written by Close via atomic CAS and checked by the engine
	// on every request (wired in M3-04; requests after Close fail with
	// ErrClientClosed).
	closed atomic.Bool
}

// New creates a *Client with the default configuration (10-arch §4.1):
//
//   - httpClient: a fresh &http.Client{}
//   - logger: logr.Discard() (zero-overhead no-op logging)
//   - reverseResponseHooks: true (post-hooks run in reverse order)
//   - retryCount: 0 (no retry)
//   - encoders/decoders: the built-in JSON codec registered for
//     "application/json" (CFG-004)
//
// Every other field is zero: no base URL, no timeouts (all three layers
// unbounded), no body limits, errorOnNon2xx and allowHostOverride disabled.
// Per A7 setters and New never fail; configuration validation is deferred to
// the execute path.
func New() *Client {
	c := &Client{
		httpClient:           &http.Client{},
		logger:               logr.Discard(),
		reverseResponseHooks: true,
		retryCount:           0,
		encoders:             make(map[string]Encoder, 2),
		decoders:             make(map[string]Decoder, 2),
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
// request Host (SSRF guard, 11-api §2.2). Default false: the engine keeps
// the Host derived from the URL.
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
// no timeout (default).
func (c *Client) SetTimeout(d time.Duration) *Client {
	c.requestTimeout = d
	return c
}

// SetTotalTimeout sets the timeout wrapping the whole logical request,
// including all retry attempts and backoff waits (11-api §8.4). On expiry
// all subsequent attempts fail through cascading context cancellation. 0
// means no timeout (default).
func (c *Client) SetTotalTimeout(d time.Duration) *Client {
	c.totalTimeout = d
	return c
}

// SetRetryTimeout caps a single backoff wait between retry attempts,
// preventing unbounded exponential growth (11-api §8.4). 0 means no cap
// (default).
func (c *Client) SetRetryTimeout(d time.Duration) *Client {
	c.retryTimeout = d
	return c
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
