package resty_test

// GoDoc examples for the resty core API (roadmap §6.1 deliverable, M4-01).
//
// These examples are the SSOT material for the README (M4-05): each one
// demonstrates exactly one feature of the public API, written from the
// external test package (resty_test) so every shown usage compiles against
// the exported API surface only. Style references: docs/design/11-api-
// design.md §10 (complete examples) and docs/design/15-integration-
// ecosystem.md §2.5/§8.1 (error-handling and teardown idioms).
//
// Output determinism: every example serves from an in-example
// httptest.Server (deferred Close) and prints only definite values — status
// codes and decoded fields — never timings, addresses, or random values.
// Every client is closed (defer client.Close()) so its idle connections and
// their goroutines are released before the package-wide goleak guard
// (leak_test.go TestMain) verifies the whole test binary.

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"time"

	"github.com/shengyanli1982/resty"
)

// ExampleClient_R shows the basic request flow: R creates a new *Request
// inheriting the client configuration, SetResult injects the value the
// engine decodes the JSON response into, and Get executes the request
// against the client's base URL (11-api §10.1).
func ExampleClient_R() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":7,"name":"Alice"}`))
	}))
	defer srv.Close()

	client := resty.New().SetBaseURL(srv.URL)
	defer client.Close()

	type User struct {
		ID   int    `json:"id"`
		Name string `json:"name"`
	}
	var user User

	resp, err := client.R().
		SetResult(&user).
		Get("/users/7")
	if err != nil {
		fmt.Println("error:", err)
		return
	}

	fmt.Println("status:", resp.StatusCode())
	fmt.Println("user:", user.ID, user.Name)
	// Output:
	// status: 200
	// user: 7 Alice
}

// ExampleClient_OnBeforeRequest registers an HK-001 hook that runs before
// every request attempt, here adding a tenant header to the outgoing
// request. Hook mutations MUST be idempotent because the hook also runs
// again on each retry attempt (11-api §5).
func ExampleClient_OnBeforeRequest() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("tenant: " + r.Header.Get("X-Tenant-ID") + "\n"))
	}))
	defer srv.Close()

	client := resty.New().
		SetBaseURL(srv.URL).
		OnBeforeRequest(func(ctx context.Context, req *resty.Request) error {
			req.SetHeader("X-Tenant-ID", "acme")
			return nil
		})
	defer client.Close()

	resp, err := client.R().Get("/profile")
	if err != nil {
		fmt.Println("error:", err)
		return
	}

	fmt.Print(resp.String())
	// Output:
	// tenant: acme
}

// ExampleClient_SetDecoder registers a custom decoder for a response
// Content-Type beyond the built-in JSON support (HK-009). The engine routes
// the response body to the decoder registered for its media type, so
// SetResult decodes the XML response into the injected value (11-api §10.3).
func ExampleClient_SetDecoder() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<feed><title>Release Notes</title><entries>2</entries></feed>`))
	}))
	defer srv.Close()

	client := resty.New().
		SetBaseURL(srv.URL).
		SetDecoder("application/xml", resty.DecoderFunc(func(r io.Reader, v any) error {
			return xml.NewDecoder(r).Decode(v)
		}))
	defer client.Close()

	type Feed struct {
		Title   string `xml:"title"`
		Entries int    `xml:"entries"`
	}
	var feed Feed

	resp, err := client.R().
		SetHeader("Accept", "application/xml").
		SetResult(&feed).
		Get("/feed.xml")
	if err != nil {
		fmt.Println("error:", err)
		return
	}

	fmt.Println(resp.StatusCode(), feed.Title, feed.Entries)
	// Output:
	// 200 Release Notes 2
}

// ExampleRequest_SetResult decodes a JSON response into a user-provided
// value: SetResult(&v) hands the engine a pointer that the built-in JSON
// decoder fills once the response body is buffered. The request body is a
// map encoded as JSON by the matching registered encoder (11-api §10.2).
func ExampleRequest_SetResult() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":1001,"name":"Alice","tags":["admin","dev"]}`))
	}))
	defer srv.Close()

	client := resty.New().SetBaseURL(srv.URL)
	defer client.Close()

	type User struct {
		ID   int      `json:"id"`
		Name string   `json:"name"`
		Tags []string `json:"tags"`
	}
	var created User

	resp, err := client.R().
		SetHeader("Content-Type", "application/json").
		SetBody(map[string]any{"name": "Alice"}).
		SetResult(&created).
		Post("/users")
	if err != nil {
		fmt.Println("error:", err)
		return
	}

	fmt.Println("status:", resp.StatusCode())
	fmt.Println("created:", created.ID, created.Name, created.Tags)
	// Output:
	// status: 201
	// created: 1001 Alice [admin dev]
}

// traceTransport is an http.RoundTripper decorator that stamps a fixed
// tracing header onto every wire request before delegating to the wrapped
// transport — one onion layer in the HK-007 decoration chain.
type traceTransport struct {
	next http.RoundTripper
}

// RoundTrip implements http.RoundTripper. Per the RoundTripper contract the
// request is cloned before being modified, never mutated in place
// (11-api §5 HK-007).
func (t traceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	wire := req.Clone(req.Context())
	wire.Header.Set("X-Trace-Mode", "on")
	return t.next.RoundTrip(wire)
}

// ExampleClient_WrapTransport decorates the base transport (HK-007): each
// registered wrapper becomes one onion layer around the transport the engine
// builds, observing or rewriting requests at the wire level — below every
// resty middleware and hook (11-api §10.6).
func ExampleClient_WrapTransport() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("trace: " + r.Header.Get("X-Trace-Mode") + "\n"))
	}))
	defer srv.Close()

	client := resty.New().
		SetBaseURL(srv.URL).
		WrapTransport(func(rt http.RoundTripper) http.RoundTripper {
			return traceTransport{next: rt}
		})
	defer client.Close()

	resp, err := client.R().Get("/ping")
	if err != nil {
		fmt.Println("error:", err)
		return
	}

	fmt.Print(resp.String())
	// Output:
	// trace: on
}

// ExampleClient_SetRetryCount configures the retry loop: SetRetryCount
// grants up to three retries (four attempts in total), AddRetryCondition
// (HK-004) retries on network errors or 5xx responses, and the fixed
// backoff keeps the wait between attempts short and deterministic. The
// server below answers 503 twice before reporting healthy (11-api §10.4).
func ExampleClient_SetRetryCount() {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("healthy\n"))
	}))
	defer srv.Close()

	client := resty.New().
		SetBaseURL(srv.URL).
		SetRetryCount(3).
		SetBackoffFunc(resty.FixedBackoff(time.Millisecond)).
		AddRetryCondition(func(ctx context.Context, req *resty.Request, resp *resty.Response, err error) bool {
			return err != nil || resp.StatusCode() >= 500
		})
	defer client.Close()

	resp, err := client.R().Get("/flaky")
	if err != nil {
		fmt.Println("error:", err)
		return
	}

	fmt.Println("status:", resp.StatusCode())
	fmt.Println("requests:", requests.Load())
	// Output:
	// status: 200
	// requests: 3
}

// ExampleClient_Close shows the client lifecycle: Close releases the idle
// connections and their goroutines — wire it into a graceful-shutdown
// registry such as gs.RegisterCancelHandles(client.Close) (15-eco §4.1).
// Close is idempotent, and requests issued after Close fail fast with
// ErrClientClosed without touching the network.
func ExampleClient_Close() {
	client := resty.New()
	client.Close()

	_, err := client.R().Get("https://api.example.com/users")
	fmt.Println(errors.Is(err, resty.ErrClientClosed))

	client.Close() // idempotent: a repeated Close is a no-op
	// Output:
	// true
}
