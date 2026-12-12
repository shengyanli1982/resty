package resty

import "net/http"

// This file exposes the user-facing execution API (11-api §3.7). Every
// method here is a thin wrapper funneling into the engine entry point
// (*Request).execute — internal contract C-01 — so all error, response and
// context semantics are defined in exactly one place (middleware.go).

// Execute dispatches the request with the given HTTP method and url and
// returns the response (11-api §3.7). A relative url is resolved against the
// client base URL (T-95); an absolute url bypasses it (T-96). The *Request
// is single-use: all configuration MUST be set before this call.
//
// Error semantics (contract C-01): engine-level failures (closed client,
// transport, codec) return a non-nil error; non-2xx responses return
// err == nil unless SetErrorOnNon2xx is enabled (T-98/T-99) — check
// resp.IsError() for the HTTP outcome.
func (r *Request) Execute(method, url string) (*Response, error) {
	return r.execute(method, url)
}

// Send is an alias of Execute (semantic naming for chained reading, 11-api
// §3.7); the behavior is identical.
func (r *Request) Send(method, url string) (*Response, error) {
	return r.execute(method, url)
}

// Get dispatches a GET request to url. It is shorthand for
// Execute(http.MethodGet, url); a relative url is resolved against the
// client base URL. To pass a context, use SetContext before calling.
func (r *Request) Get(url string) (*Response, error) {
	return r.execute(http.MethodGet, url)
}

// Post dispatches a POST request to url. Shorthand for
// Execute(http.MethodPost, url); semantics match Get.
func (r *Request) Post(url string) (*Response, error) {
	return r.execute(http.MethodPost, url)
}

// Put dispatches a PUT request to url. Shorthand for
// Execute(http.MethodPut, url); semantics match Get.
func (r *Request) Put(url string) (*Response, error) {
	return r.execute(http.MethodPut, url)
}

// Patch dispatches a PATCH request to url. Shorthand for
// Execute(http.MethodPatch, url); semantics match Get.
func (r *Request) Patch(url string) (*Response, error) {
	return r.execute(http.MethodPatch, url)
}

// Delete dispatches a DELETE request to url. Shorthand for
// Execute(http.MethodDelete, url); semantics match Get.
func (r *Request) Delete(url string) (*Response, error) {
	return r.execute(http.MethodDelete, url)
}

// Head dispatches a HEAD request to url. Shorthand for
// Execute(http.MethodHead, url); semantics match Get.
func (r *Request) Head(url string) (*Response, error) {
	return r.execute(http.MethodHead, url)
}

// Options dispatches an OPTIONS request to url. Shorthand for
// Execute(http.MethodOptions, url); semantics match Get.
func (r *Request) Options(url string) (*Response, error) {
	return r.execute(http.MethodOptions, url)
}
