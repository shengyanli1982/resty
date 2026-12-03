package resty

// Orchestration-engine tests for middleware.go (M1 scope).
//
// SSOT: docs/design/10-architecture.md §7 (data-flow ordering),
// docs/design/12-performance-resource-safety.md §3 (single-point body
// buffering + close) and §6.2 rule 9 (Content-Length preallocation),
// docs/design/14-testing-strategy.md §3.2/§4. Assertions are derived from the
// design documents, never reverse-engineered from the implementation.
//
// Helpers in this file carry the mid* prefix and are confined here so the
// parallel same-package test waves never collide (C-12).

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// midRecorder records ordered pipeline events plus the facts of the built
// *http.Request captured at RoundTrip time, so the orchestration order can be
// asserted after execute returns.
type midRecorder struct {
	mu     sync.Mutex
	events []string

	gotMethod string
	gotURL    string
	gotCT     string
	gotBody   string
}

// record appends a pipeline event under the mutex (safe under -race).
func (r *midRecorder) record(event string) {
	r.mu.Lock()
	r.events = append(r.events, event)
	r.mu.Unlock()
}

// captureRequest stores the built-request facts observed by the RoundTripper.
func (r *midRecorder) captureRequest(req *http.Request, body string) {
	r.mu.Lock()
	r.gotMethod = req.Method
	r.gotURL = req.URL.String()
	r.gotCT = req.Header.Get("Content-Type")
	r.gotBody = body
	r.mu.Unlock()
}

// snapshot returns a copy of the recorded event order.
func (r *midRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

// midRecordingBody is the response body used by the orchestration-order test:
// it records the buffering stage on the first Read and the single-point close
// on Close (10-arch §7, 12-perf §3.1).
type midRecordingBody struct {
	r          io.Reader
	rec        *midRecorder
	bufferOnce sync.Once
}

// Read records the buffer event once, then delegates to the wrapped reader.
func (b *midRecordingBody) Read(p []byte) (int, error) {
	b.bufferOnce.Do(func() { b.rec.record("buffer") })
	return b.r.Read(p)
}

// Close records the close event (single-point close, 12-perf §3.1).
func (b *midRecordingBody) Close() error {
	b.rec.record("close")
	return nil
}

// midStubResponse builds a synthetic *http.Response carrying bodyRC as its
// Body, so close tracking works without a real network round trip.
func midStubResponse(req *http.Request, status int, contentType string, bodyRC io.ReadCloser, contentLength int64) *http.Response {
	header := http.Header{}
	if contentType != "" {
		header.Set("Content-Type", contentType)
	}
	return &http.Response{
		StatusCode:    status,
		Status:        strconv.Itoa(status) + " " + http.StatusText(status),
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        header,
		Body:          bodyRC,
		ContentLength: contentLength,
		Request:       req,
	}
}

// midCloseIdleConns registers a GLOBAL http.DefaultTransport idle sweep so
// real-request tests keep the package-wide goleak guard (leak_test.go) green
// for stdlib/fallback transports. P2-11 note: New() clients pool keep-alive
// connections on their own private clone — released via newTestClient's
// t.Cleanup(c.Close) or an explicit Close in the test body.
func midCloseIdleConns(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		http.DefaultTransport.(*http.Transport).CloseIdleConnections()
	})
}

// TestMiddleware_OrchestrationOrder pins the §7 data-flow ordering of the M1
// pipeline: encode -> build -> RoundTrip -> buffer, with the single-point
// close firing when the attempt frame returns and decode running last as the
// post-loop step (hook spec §5.1.2 step 14b, P1-2). A custom RoundTripper
// observes the built request and the response-body lifecycle.
func TestMiddleware_OrchestrationOrder(t *testing.T) {
	rec := &midRecorder{}

	c := New()
	// Custom encoder records the encode stage (HK-008) and emits known bytes.
	c.SetEncoder("application/json", EncoderFunc(func(w io.Writer, v any) error {
		rec.record("encode")
		_, err := w.Write([]byte(`{"encoded":true}`))
		return err
	}))
	// Custom decoder records the decode stage (HK-009).
	c.SetDecoder("application/json", DecoderFunc(func(r io.Reader, v any) error {
		rec.record("decode")
		return nil
	}))
	// Custom RoundTripper records the round-trip stage, captures the built
	// request and returns a body that records buffer/close.
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		rec.record("roundtrip")
		reqBody, _ := io.ReadAll(req.Body)
		rec.captureRequest(req, string(reqBody))

		const respBody = `{"ok":true}`
		return &http.Response{
			StatusCode:    http.StatusOK,
			Status:        "200 OK",
			Proto:         "HTTP/1.1",
			ProtoMajor:    1,
			ProtoMinor:    1,
			Header:        http.Header{"Content-Type": []string{"application/json"}},
			Body:          &midRecordingBody{r: strings.NewReader(respBody), rec: rec},
			ContentLength: int64(len(respBody)),
			Request:       req,
		}, nil
	})

	var target map[string]any
	resp, err := c.R().
		SetBody(map[string]any{"a": 1}).
		SetResult(&target).
		Execute(http.MethodPost, "/orchestrate")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	// Ordering of the orchestration main flow (10-arch §7 + hook spec §5.1.2):
	// the close is the deferred single-point cleanup that fires when the
	// attempt frame returns; decode (HK-009) now runs AFTER the retry loop
	// exits (step 14b, P1-2), so it observes the already-closed body via the
	// in-memory buffer — which also satisfies HK-011's "Body MUST already be
	// closed" precondition (§4.1.1). Hence close precedes decode.
	require.Equal(t,
		[]string{"encode", "roundtrip", "buffer", "close", "decode"},
		rec.snapshot(),
		"pipeline stages MUST run in the §7 / §5.1.2 data-flow order")

	// The build stage produced a request carrying the encoded body and the
	// default Content-Type for an encoded body (T-103), proving encode->build.
	require.Equal(t, http.MethodPost, rec.gotMethod)
	require.Contains(t, rec.gotURL, "/orchestrate")
	require.Equal(t, `{"encoded":true}`, rec.gotBody)
	require.Equal(t, "application/json", rec.gotCT)
}

// === M2-14: hook order invariant assertions (R3 per-milestone regression
// first test, roadmap Key Finding 2) ===

// TestMiddleware_HookOrderInvariant replays the complete orchestration chain
// through hookRecorder and pins the hook spec §5.1.2 design invariant (SSOT;
// the roadmap §9.13 order it supersedes placed decode before HK-004 — the
// P1-2 fix aligns these assertions with the hook spec):
//
//	per attempt: encode(HK-008) → HK-001 → HK-010 → RoundTrip → HK-002 → HK-004 → [HK-005 → loop]
//	after loop:  decode(HK-009) → HK-011   (once on the final response, step 14b)
//
// Coverage: the client+request two-level segmented iteration (hook spec
// §5.3.1: forward hooks run client-segment first, post hooks HK-002/HK-011
// run reversed by default), the SetReverseResponseHooks escape switch in both
// states (§6.3.1/§6.4.2a) and the retry leg ending in HK-005 (§4.1.1). The
// RoundTrip stage is observed through a synthetic base transport, so the
// sequence assertions are network-free and deterministic. HK-004 uses the
// default OR early-exit (hook spec §6.4.2a): on a retry-triggering 5xx the
// client-level true skips the request-level predicate (T-08 semantics).
func TestMiddleware_HookOrderInvariant(t *testing.T) {
	// setupChain wires every observable stage at the CLIENT level into hr:
	// the codec stages via recording JSON encoder/decoder (HK-008/HK-009),
	// the hook points HK-001/002/004/005/010/011, and the RoundTrip via a
	// synthetic transport serving statuses[i] on call i (200 afterwards).
	setupChain := func(t *testing.T, hr *hookRecorder, reverse bool, retry bool, statuses ...int) (*Client, *atomic.Int32) {
		t.Helper()
		c := New()
		var trips atomic.Int32

		c.SetEncoder("application/json", EncoderFunc(func(w io.Writer, _ any) error {
			hr.record(HookIDRequestEncoder, "codec", 0)
			_, err := w.Write([]byte(`{"req":true}`))
			return err
		}))
		c.SetDecoder("application/json", DecoderFunc(func(io.Reader, any) error {
			hr.record(HookIDResponseDecoder, "codec", 0)
			return nil
		}))
		c.OnBeforeRequest(func(context.Context, *Request) error {
			hr.record(HookIDOnBeforeRequest, "client", 0)
			return nil
		})
		c.OnRequestBuilt(func(context.Context, *http.Request) error {
			hr.record(HookIDOnRequestBuilt, "client", 0)
			return nil
		})
		c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
		c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			i := int(trips.Add(1)) - 1
			hr.record("RoundTrip", "engine", 0)
			status := http.StatusOK
			if i < len(statuses) {
				status = statuses[i]
			}
			payload := `{"ok":true}`
			if status >= 500 {
				payload = `{"err":"boom"}`
			}
			return midStubResponse(req, status, "application/json",
				io.NopCloser(strings.NewReader(payload)), int64(len(payload))), nil
		})
		c.OnAfterResponse(func(context.Context, *Request, *Response) error {
			hr.record(HookIDOnAfterResponse, "client", 0)
			return nil
		})
		c.OnAfterDecode(func(context.Context, *Request, *Response, any, error) {
			hr.record(HookIDOnAfterDecode, "client", 0)
		})
		c.AddRetryCondition(func(_ context.Context, _ *Request, resp *Response, _ error) bool {
			hr.record(HookIDRetryCondition, "client", 0)
			return resp != nil && resp.StatusCode() >= 500
		})
		c.OnRetry(func(_ context.Context, _ *Request, _ *Response, _ error, attempt int) {
			// The frozen 14-testing §4.4 record signature has no attempt
			// parameter: append directly under the recorder mutex (T-10
			// pattern; serial same-goroutine dispatch, hook spec §5.1.1).
			hr.mu.Lock()
			hr.calls = append(hr.calls, hookCall{HookID: HookIDOnRetry, Level: "client", Index: 0, Attempt: attempt})
			hr.mu.Unlock()
		})

		if !reverse {
			c.SetReverseResponseHooks(false)
		}
		if retry {
			c.SetRetryCount(1).SetBackoffFunc(FixedBackoff(time.Millisecond))
		}
		return c, &trips
	}

	// wireRequestLevel adds the REQUEST-level segment for the two-level
	// segmented-iteration assertion (hook spec §5.3.1).
	wireRequestLevel := func(hr *hookRecorder, c *Client) *Request {
		r := c.R()
		r.OnBeforeRequest(func(context.Context, *Request) error {
			hr.record(HookIDOnBeforeRequest, "request", 0)
			return nil
		})
		r.OnRequestBuilt(func(context.Context, *http.Request) error {
			hr.record(HookIDOnRequestBuilt, "request", 0)
			return nil
		})
		r.OnAfterResponse(func(context.Context, *Request, *Response) error {
			hr.record(HookIDOnAfterResponse, "request", 0)
			return nil
		})
		r.OnAfterDecode(func(context.Context, *Request, *Response, any, error) {
			hr.record(HookIDOnAfterDecode, "request", 0)
		})
		r.AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			hr.record(HookIDRetryCondition, "request", 0)
			return false
		})
		return r
	}

	t.Run("full chain default reverse", func(t *testing.T) {
		var hr hookRecorder
		c, trips := setupChain(t, &hr, true, false)
		r := wireRequestLevel(&hr, c)

		var target map[string]any
		resp, err := r.
			SetBody(map[string]any{"a": 1}). // pending body → HK-008 fires
			SetResult(&target).              // bound target → HK-009 fires
			Execute(http.MethodPost, "/order-invariant")
		require.NoError(t, err)
		require.True(t, resp.IsSuccess())
		require.Equal(t, int32(1), trips.Load())

		require.Equal(t, []string{
			"HK-008/codec/0", // encode
			"HK-001/client/0", "HK-001/request/0",
			"HK-010/client/0", "HK-010/request/0",
			"RoundTrip/engine/0",
			"HK-002/request/0", "HK-002/client/0", // reversed: request segment exits first
			"HK-004/client/0", "HK-004/request/0", // false,false → no retry → no HK-005
			"HK-009/codec/0",                      // decode (post-loop step 14b, P1-2)
			"HK-011/request/0", "HK-011/client/0", // reversed like HK-002
		}, hr.order(), "the full chain MUST follow hook spec §5.1.2 (HK-004 step 12 precedes the post-loop decode step 14b; post-hooks reversed by default)")
	})

	t.Run("full chain SetReverseResponseHooks(false)", func(t *testing.T) {
		var hr hookRecorder
		c, trips := setupChain(t, &hr, false, false)
		r := wireRequestLevel(&hr, c)

		var target map[string]any
		resp, err := r.
			SetBody(map[string]any{"a": 1}).
			SetResult(&target).
			Execute(http.MethodPost, "/order-invariant-forward")
		require.NoError(t, err)
		require.True(t, resp.IsSuccess())
		require.Equal(t, int32(1), trips.Load())

		require.Equal(t, []string{
			"HK-008/codec/0",
			"HK-001/client/0", "HK-001/request/0",
			"HK-010/client/0", "HK-010/request/0",
			"RoundTrip/engine/0",
			"HK-002/client/0", "HK-002/request/0", // escape switch: forward order
			"HK-004/client/0", "HK-004/request/0", // HK-004 (step 12) precedes decode
			"HK-009/codec/0",                      // decode (post-loop step 14b, P1-2)
			"HK-011/client/0", "HK-011/request/0", // escape switch: forward order
		}, hr.order(), "SetReverseResponseHooks(false) flips HK-002/HK-011 to forward order (§6.4.2a)")
	})

	t.Run("retry chain with HK-005", func(t *testing.T) {
		var hr hookRecorder
		c, trips := setupChain(t, &hr, true, true, http.StatusInternalServerError)
		r := wireRequestLevel(&hr, c)

		var target map[string]any
		var errTarget map[string]any
		resp, err := r.
			SetBody(map[string]any{"a": 1}).
			SetResult(&target).
			SetError(&errTarget). // P1-2: the retried 500 round MUST NOT decode into this slot
			Execute(http.MethodPost, "/order-invariant-retry")
		require.NoError(t, err, "attempt 1 → 500 (retried), attempt 2 → 200")
		require.True(t, resp.IsSuccess())
		require.Equal(t, int32(2), trips.Load(), "exactly two attempts")

		require.Equal(t, []string{
			// Attempt 1: per-attempt chain, 500 → HK-004 true → OR early-exit
			// skips the request-level predicate (T-08) → HK-005 fires. NOTE the
			// decode stage (HK-009/HK-011) is NO LONGER here: per hook spec
			// §5.1.2 it runs once after the loop (step 14b), and HK-004 (step
			// 12) is evaluated on the UNDECODED response (P1-2).
			"HK-008/codec/0",
			"HK-001/client/0", "HK-001/request/0",
			"HK-010/client/0", "HK-010/request/0",
			"RoundTrip/engine/0",
			"HK-002/request/0", "HK-002/client/0",
			"HK-004/client/0",
			"HK-005/client/0",
			// Attempt 2: NO HK-008 — the encoded bodyBytes are replayed via
			// GetBody without re-encoding or re-allocating (T-145). 200 →
			// HK-004 false on both levels → loop exits, no further HK-005.
			"HK-001/client/0", "HK-001/request/0",
			"HK-010/client/0", "HK-010/request/0",
			"RoundTrip/engine/0",
			"HK-002/request/0", "HK-002/client/0",
			"HK-004/client/0", "HK-004/request/0",
			// Post-loop (once): decode of the FINAL 200 response, then HK-011
			// in reverse order (§5.1.2 step 14b; §4.1.1 HK-011 idempotency —
			// fires exactly once per logical request, never per attempt).
			"HK-009/codec/0",
			"HK-011/request/0", "HK-011/client/0",
		}, hr.order(), "HK-004 (step 12) precedes the single post-loop decode/HK-011 (step 14b, P1-2); [HK-005] fires between attempts")

		// HK-005 attempt semantics: 1-based count of completed attempts
		// (hook spec §4.1.1, T-10: the single retry carries attempt=1).
		hr.mu.Lock()
		defer hr.mu.Unlock()
		var retryAttempts []int
		for _, call := range hr.calls {
			if call.HookID == HookIDOnRetry {
				retryAttempts = append(retryAttempts, call.Attempt)
			}
		}
		require.Equal(t, []int{1}, retryAttempts, "HK-005 fires once per retry with the 1-based attempt")
	})
}

// === M2-14: Transport / network exception group (T-79~T-84) ===
//
// Fault injection follows 14-testing §4.2 (fully local, MUST NOT touch the
// external network): unresolvable .invalid domain (RFC 2606), unroutable
// RFC 5737 TEST-NET IP, accept-then-silent / accept-then-RST raw
// net.Listeners, httptest.NewTLSServer with an untrusted root, a proxy
// pointing at a black hole and an HTTP/2 handler abort. Connection counting
// degrades to net.Conn / dial counting on Windows (14-testing Key Finding 5).

// TestNetwork_DNSFailure is T-79 (hook spec §9.1.2 category 4, §4.3.3,
// §5.4): an unresolvable domain surfaces as *net.DNSError, HK-003 fires
// exactly once with a nil resp (T-27 shape), HK-004 receives the retry
// decision, and no connection is ever created — the dial-level net.Conn
// count stays at zero, so nothing can leak.
func TestNetwork_DNSFailure(t *testing.T) {
	var dialAttempts atomic.Int32
	var connsCreated atomic.Int32
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialAttempts.Add(1)
			var d net.Dialer
			conn, err := d.DialContext(ctx, network, addr)
			if err == nil {
				connsCreated.Add(1) // net.Conn counting (14-testing Key Finding 5)
			}
			return conn, err
		},
	}
	c := New()
	c.SetTransport(tr)
	t.Cleanup(tr.CloseIdleConnections)

	onErrCalls := 0
	var onErrResp *Response
	var onErrErr error
	c.OnError(func(_ context.Context, _ *Request, resp *Response, err error) {
		onErrCalls++
		onErrResp = resp
		onErrErr = err
	})
	condCalls := 0
	var condResp *Response
	var condErr error
	c.AddRetryCondition(func(_ context.Context, _ *Request, resp *Response, err error) bool {
		condCalls++
		condResp = resp
		condErr = err
		return false
	})

	_, err := c.R().Get("http://this-domain-does-not-exist-xxxxx.invalid/")
	require.Error(t, err)

	var dnsErr *net.DNSError
	require.True(t, errors.As(err, &dnsErr), "a resolution failure MUST surface as *net.DNSError (T-79)")

	require.Equal(t, 1, onErrCalls, "HK-003 MUST fire exactly once (§4.3.3)")
	require.Nil(t, onErrResp, "no HTTP response was ever received: HK-003 resp is nil (T-27, §4.3.2)")
	require.Error(t, onErrErr)

	require.Equal(t, 1, condCalls, "the retry decision MUST be handed to HK-004 (T-79)")
	require.Error(t, condErr, "HK-004 observes the transport error as its decision material")
	require.True(t, condResp != nil || condErr != nil,
		"T-34: resp and err MUST have at least one non-nil when HK-004 is called (§4.3.2)")

	require.Equal(t, int32(1), dialAttempts.Load(), "resolution was attempted once")
	require.Equal(t, int32(0), connsCreated.Load(), "MUST NOT leak connections: none was ever created")
}

// TestNetwork_ConnectTimeoutVsReadTimeout_Distinguishable is T-80 (hook spec
// §9.1.2 category 4, §5.4.6; faults per 14-testing §4.2): a connect timeout
// (unroutable RFC 5737 TEST-NET IP) and a read timeout (accept-then-silent
// listener) MUST both be identifiable as timeouts via net.Error with
// Timeout()==true, the ctx deadline MUST take effect (errors.Is reaches
// context.DeadlineExceeded) and neither may hang indefinitely. The two
// failure classes are distinguishable by where they strike: the connect
// timeout never establishes a connection, the read timeout establishes one
// and then starves.
func TestNetwork_ConnectTimeoutVsReadTimeout_Distinguishable(t *testing.T) {
	const timeoutBudget = 150 * time.Millisecond

	t.Run("connect timeout via unroutable IP", func(t *testing.T) {
		var connsCreated atomic.Int32
		tr := &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				var d net.Dialer
				conn, err := d.DialContext(ctx, network, addr)
				if err == nil {
					connsCreated.Add(1)
				}
				return conn, err
			},
		}
		c := New()
		c.SetTransport(tr)
		c.SetTimeout(timeoutBudget) // per-attempt requestTimeout (11-api §8.4)
		t.Cleanup(tr.CloseIdleConnections)

		start := time.Now()
		_, err := c.R().Get("http://192.0.2.1:12345/") // RFC 5737 TEST-NET-1 (14-testing §4.2)
		elapsed := time.Since(start)

		require.Error(t, err)
		var netErr net.Error
		require.True(t, errors.As(err, &netErr), "the connect timeout MUST surface as net.Error (T-80)")
		require.True(t, netErr.Timeout(), "net.Error.Timeout() MUST identify the failure as a timeout")
		require.ErrorIs(t, err, context.DeadlineExceeded, "the ctx deadline MUST take effect (§5.4.6)")
		require.Less(t, elapsed, 5*time.Second, "MUST NOT hang indefinitely")
		require.Equal(t, int32(0), connsCreated.Load(),
			"a connect-phase timeout never establishes a connection — the distinguishing fact vs the read timeout")
	})

	t.Run("read timeout via silent listener", func(t *testing.T) {
		ln, listenErr := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, listenErr)
		var mu sync.Mutex
		var held []net.Conn
		acceptDone := make(chan struct{})
		go func() {
			defer close(acceptDone)
			for {
				conn, err := ln.Accept()
				if err != nil {
					return // listener closed by cleanup
				}
				// Accept but never respond (14-testing §4.2 read timeout).
				mu.Lock()
				held = append(held, conn)
				mu.Unlock()
			}
		}()
		t.Cleanup(func() {
			_ = ln.Close()
			<-acceptDone
			mu.Lock()
			for _, conn := range held {
				_ = conn.Close()
			}
			mu.Unlock()
		})

		var connsCreated atomic.Int32
		tr := &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				var d net.Dialer
				conn, err := d.DialContext(ctx, network, addr)
				if err == nil {
					connsCreated.Add(1)
				}
				return conn, err
			},
		}
		c := New()
		c.SetTransport(tr)
		c.SetTimeout(timeoutBudget)
		t.Cleanup(tr.CloseIdleConnections)

		start := time.Now()
		_, err := c.R().Get("http://" + ln.Addr().String() + "/")
		elapsed := time.Since(start)

		require.Error(t, err)
		var netErr net.Error
		require.True(t, errors.As(err, &netErr), "the read timeout MUST surface as net.Error (T-80)")
		require.True(t, netErr.Timeout(), "net.Error.Timeout() MUST identify the failure as a timeout")
		require.ErrorIs(t, err, context.DeadlineExceeded, "the ctx deadline MUST take effect (§5.4.6)")
		require.Less(t, elapsed, 5*time.Second, "MUST NOT hang indefinitely")
		require.Equal(t, int32(1), connsCreated.Load(),
			"a read-phase timeout establishes the connection first — the distinguishing fact vs the connect timeout")
		mu.Lock()
		accepted := len(held)
		mu.Unlock()
		require.Equal(t, 1, accepted, "the server side saw the established connection starve")
	})
}

// TestNetwork_TLSCertVerifyFailure is T-81 (hook spec §9.1.2 category 4,
// §7.1, §6.5; fault per 14-testing §4.2): against an httptest.NewTLSServer
// self-signed certificate that the client does not trust, the engine MUST
// return a certificate verification error and MUST NOT silently degrade to
// plaintext — the handler is never reached. The InsecureSkipVerify escape is
// a declared risk (§7.1), not a default.
func TestNetwork_TLSCertVerifyFailure(t *testing.T) {
	var hits atomic.Int32
	srv := newTestTLSServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	c := New().SetBaseURL(srv.URL) // trusts the system roots only — NOT the test CA

	resp, err := c.R().Get("/")
	require.Error(t, err, "an untrusted self-signed certificate MUST fail verification (T-81)")

	var certErr *tls.CertificateVerificationError
	require.True(t, errors.As(err, &certErr),
		"the failure MUST be a certificate verification error — never a silent plaintext fallback")
	require.Equal(t, int32(0), hits.Load(), "the handler MUST NOT be reached: no silent downgrade")
	require.NotNil(t, resp, "engine-level failures still return a Response (C-01)")
	require.Equal(t, 0, resp.StatusCode())
	require.Nil(t, resp.RawResponse())
}

// TestNetwork_ConnectionReset_ECONNRESET is T-82 (hook spec §9.1.2 category
// 4, §5.4.6, §4.3.3; fault per 14-testing §4.2: accept then immediate RST
// via SetLinger(0)+Close): the engine MUST return the error and fire HK-003
// (resp nil — nothing was received), the retry decision MUST be handed to
// HK-004, and the reset connection MUST NOT return to the pool — the
// follow-up request provably requires a fresh accept.
func TestNetwork_ConnectionReset_ECONNRESET(t *testing.T) {
	ln, listenErr := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, listenErr)
	var accepts atomic.Int32
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			if accepts.Add(1) == 1 {
				// First connection: RST instead of a graceful FIN
				// (14-testing §4.2 connection reset).
				if tc, ok := conn.(*net.TCPConn); ok {
					_ = tc.SetLinger(0)
				}
				_ = conn.Close()
				continue
			}
			// Later connections: serve one minimal valid response.
			br := bufio.NewReader(conn)
			for {
				line, rerr := br.ReadString('\n')
				if rerr != nil || line == "\r\n" || line == "\n" {
					break
				}
			}
			_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"))
			_ = conn.Close()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-acceptDone
	})

	tr := &http.Transport{}
	c := New()
	c.SetTransport(tr)
	t.Cleanup(tr.CloseIdleConnections)

	onErrCalls := 0
	var onErrResp *Response
	c.OnError(func(_ context.Context, _ *Request, resp *Response, _ error) {
		onErrCalls++
		onErrResp = resp
	})
	condCalls := 0
	var condResp *Response
	var condErr error
	c.AddRetryCondition(func(_ context.Context, _ *Request, resp *Response, err error) bool {
		condCalls++
		condResp = resp
		condErr = err
		return false
	})

	base := "http://" + ln.Addr().String() + "/"
	_, err := c.R().Get(base)
	require.Error(t, err, "the RST MUST surface as an error (T-82)")
	require.Equal(t, 1, onErrCalls, "HK-003 MUST fire (§4.3.3)")
	require.Nil(t, onErrResp, "nothing was received: HK-003 resp is nil (§4.3.2, T-27 shape)")
	require.Equal(t, 1, condCalls, "the retry decision MUST be handed to HK-004 (T-82)")
	require.Error(t, condErr, "HK-004 observes the reset error as its decision material")
	require.True(t, condResp != nil || condErr != nil,
		"T-34: resp and err MUST have at least one non-nil when HK-004 is called (§4.3.2)")

	// The follow-up succeeds only via a brand-new accept: the reset
	// connection was discarded, never returned to the pool.
	resp2, err2 := c.R().Get(base)
	require.NoError(t, err2)
	require.Equal(t, http.StatusOK, resp2.StatusCode())
	require.Equal(t, "ok", resp2.String())
	require.Equal(t, int32(2), accepts.Load(),
		"the reset connection MUST NOT return to the pool: a fresh connection was required (T-82)")
}

// TestNetwork_ProxyUnreachable is T-83 (hook spec §9.1.2 category 4, §6.5,
// §5.4.6; fault per 14-testing §4.2: Transport.Proxy → http://192.0.2.1:1/):
// dispatching through an unreachable proxy MUST return the proxy-connection
// error, MUST NOT hang (the attempt ctx/SetTimeout bounds it) and MUST NOT
// bypass the proxy — the target server is never hit.
func TestNetwork_ProxyUnreachable(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	proxyURL, parseErr := url.Parse("http://192.0.2.1:1/") // RFC 5737 black hole (14-testing §4.2)
	require.NoError(t, parseErr)
	tr := &http.Transport{Proxy: http.ProxyURL(proxyURL)}

	c := New().SetBaseURL(srv.URL)
	c.SetTransport(tr)
	c.SetTimeout(300 * time.Millisecond) // the ctx/timeout bound (T-83)
	t.Cleanup(tr.CloseIdleConnections)

	start := time.Now()
	_, err := c.R().Get("/")
	elapsed := time.Since(start)

	require.Error(t, err, "the unreachable proxy MUST produce a connection error (T-83)")
	require.Equal(t, int32(0), hits.Load(), "MUST NOT bypass the proxy and connect directly")
	require.Less(t, elapsed, 5*time.Second, "MUST NOT hang: the attempt timeout bounds the proxy dial (§5.4.6)")
}

// TestNetwork_HTTP2StreamReset is T-84 (hook spec §9.1.2 category 4, §5.4.7,
// §5.4.1): an HTTP/2 server that sent response headers and then resets the
// stream (handler abort → RST_STREAM, 14-testing §4.2) MUST surface as an
// error — never a panic — with the partial payload withheld, HK-003 firing
// on the partially received response. Stdlib-only adaptation: cleartext h2c
// requires golang.org/x/net/http2 (not a dependency of this module, and
// adding one is out of scope), so the RST_STREAM is produced over
// ALPN-negotiated h2 on a TLS test server — the HTTP/2 stream semantics are
// identical. The active_requests gauge round-trip (§5.4.7) for this reset
// scenario is not asserted here; the generic +1/−1 round-trip is covered at
// the metrics layer (metrics_test.go) since the M3-05 MetricsRecorder
// wiring.
func TestNetwork_HTTP2StreamReset(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.Header().Set("Content-Length", "100") // promise more than will ever arrive
		w.WriteHeader(http.StatusOK)            // headers go out first (T-84)
		w.(http.Flusher).Flush()
		_, _ = w.Write([]byte("partial"))
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler) // → the h2 server resets the stream (RST_STREAM)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)

	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	tr := &http.Transport{
		TLSClientConfig:   &tls.Config{RootCAs: pool},
		ForceAttemptHTTP2: true,
	}
	c := New().SetBaseURL(srv.URL)
	c.SetTransport(tr)
	t.Cleanup(tr.CloseIdleConnections)

	onErrCalls := 0
	var onErrResp *Response
	c.OnError(func(_ context.Context, _ *Request, resp *Response, _ error) {
		onErrCalls++
		onErrResp = resp
	})

	resp, err := c.R().Get("/")
	require.Error(t, err, "a stream reset after headers MUST surface as an error (T-84)")
	require.Contains(t, err.Error(), "stream error",
		"the failure is a stream-level reset (RST_STREAM), not a silent truncation")
	require.NotNil(t, resp)
	require.Equal(t, "HTTP/2.0", resp.Proto(), "precondition: the exchange really ran over HTTP/2")
	require.Nil(t, resp.Bytes(), "the partial payload MUST NOT be exposed as success")
	require.Equal(t, 1, onErrCalls, "HK-003 MUST fire on the final failure")
	require.NotNil(t, onErrResp, "the headers were received: HK-003 observes the partial response (§4.3.2)")
	require.Equal(t, http.StatusOK, onErrResp.StatusCode())
	// Reaching this point proves the engine did not panic (T-84).
}

// TestMiddleware_BodyClosedOnSuccess pins the single-point close guarantee on
// the success path (12-perf §3.1): the buffered response body is closed
// exactly once by the engine's deferred drainAndClose.
func TestMiddleware_BodyClosedOnSuccess(t *testing.T) {
	body := []byte(`{"ok":true}`)
	trc := &trackingReadCloser{Reader: bytes.NewReader(body)}

	c := New()
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusOK, "application/json", trc, int64(len(body))), nil
	})

	resp, err := c.R().Get("/ok")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())
	require.True(t, trc.closed.Load(), "body MUST be closed on the success path (12-perf §3.1)")
	require.Equal(t, int32(1), trc.closeCount.Load(), "single-point close: Close MUST run exactly once")
}

// TestMiddleware_BodyClosedOnHTTPError pins the single-point close on the
// non-2xx path (12-perf §3.1): with errorOnNon2xx disabled (default) a 500 is
// not an error, yet the body is still closed exactly once.
func TestMiddleware_BodyClosedOnHTTPError(t *testing.T) {
	body := []byte(`{"error":"boom"}`)
	trc := &trackingReadCloser{Reader: bytes.NewReader(body)}

	c := New()            // errorOnNon2xx defaults to false
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusInternalServerError, "application/json", trc, int64(len(body))), nil
	})

	resp, err := c.R().Get("/fail")
	require.NoError(t, err, "non-2xx MUST NOT be an error when errorOnNon2xx is off (T-99)")
	require.True(t, resp.IsError())
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode())
	require.True(t, trc.closed.Load(), "body MUST be closed on the HTTP-error path (12-perf §3.1)")
	require.Equal(t, int32(1), trc.closeCount.Load(), "single-point close: Close MUST run exactly once")
}

// TestMiddleware_BodyClosedOnDecodeFailure pins the single-point close on the
// decode-failure path (12-perf §3.1): a codec error short-circuits the return,
// but the deferred drainAndClose still closes the body exactly once.
func TestMiddleware_BodyClosedOnDecodeFailure(t *testing.T) {
	body := []byte(`not valid json`)
	trc := &trackingReadCloser{Reader: bytes.NewReader(body)}

	c := New()            // built-in JSON decoder
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusOK, "application/json", trc, int64(len(body))), nil
	})

	var target map[string]any
	resp, err := c.R().SetResult(&target).Get("/bad-json")
	require.Error(t, err, "a decode failure MUST surface as an error (C4)")
	require.NotNil(t, resp)
	require.True(t, trc.closed.Load(), "body MUST be closed on the decode-failure path (12-perf §3.1)")
	require.Equal(t, int32(1), trc.closeCount.Load(), "single-point close: Close MUST run exactly once")
}

// midDrainProbeBody wraps a source reader and records the Read/Close
// lifecycle so the conditional-cleanup contract (signal-driven defer) can be
// pinned: on the non-truncated success path the exhausted body MUST NOT be
// read again after EOF (no redundant drain), while the truncated path MUST
// keep draining the remainder before closing exactly once.
type midDrainProbeBody struct {
	r io.Reader

	mu        sync.Mutex
	afterEOF  int   // Read calls made once the source already hit EOF
	closes    int   // Close calls
	bytesRead int64 // total bytes pulled through the source
	atEOF     bool
}

// Read counts post-EOF calls, then delegates to the wrapped reader. The Read
// that itself reports EOF is not counted — ReadFrom's EOF probe is expected;
// only calls after it pin a redundant drain.
func (b *midDrainProbeBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	if b.atEOF {
		b.afterEOF++
	}
	b.mu.Unlock()
	n, err := b.r.Read(p)
	b.mu.Lock()
	b.bytesRead += int64(n)
	if err == io.EOF {
		b.atEOF = true
	}
	b.mu.Unlock()
	return n, err
}

// Close records the call and always returns nil.
func (b *midDrainProbeBody) Close() error {
	b.mu.Lock()
	b.closes++
	b.mu.Unlock()
	return nil
}

// stats snapshots the recorded lifecycle under the mutex (race-safe).
func (b *midDrainProbeBody) stats() (afterEOF, closes int, bytesRead int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.afterEOF, b.closes, b.bytesRead
}

// midDrainFailBody yields firstRead once, then fails every subsequent Read
// with failErr — the failure-path fixture: ReadFrom surfaces the error, and
// the engine's synchronous drain MUST still attempt reads (recorded as
// afterFail) before closing exactly once.
type midDrainFailBody struct {
	firstRead []byte
	failErr   error

	mu        sync.Mutex
	sent      bool
	afterFail int
	closes    int
}

// Read returns the fixture bytes once, then the fixture error forever.
func (b *midDrainFailBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.sent {
		b.sent = true
		n := copy(p, b.firstRead)
		return n, nil
	}
	b.afterFail++
	return 0, b.failErr
}

// Close records the call and always returns nil.
func (b *midDrainFailBody) Close() error {
	b.mu.Lock()
	b.closes++
	b.mu.Unlock()
	return nil
}

// TestMiddleware_SuccessNoDrainAfterEOF pins the drain-skip half of the
// conditional cleanup: a fully buffered (ReadFrom hit EOF, not truncated)
// body is closed without a drain — io.CopyN's EOF probe read would surface
// as a Read call after EOF, so afterEOF == 0 is the regression pin. The 1
// alloc/Request the drain's LimitReader cost is gone on this path.
func TestMiddleware_SuccessNoDrainAfterEOF(t *testing.T) {
	body := []byte(`{"ok":true}`)
	probe := &midDrainProbeBody{r: bytes.NewReader(body)}

	c := New()
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusOK, "application/json", probe, int64(len(body))), nil
	})

	resp, err := c.R().Get("/ok")
	require.NoError(t, err)
	require.True(t, resp.IsSuccess())

	afterEOF, closes, bytesRead := probe.stats()
	require.Equal(t, int64(len(body)), bytesRead, "the body MUST be fully buffered")
	require.Equal(t, 0, afterEOF, "an exhausted body MUST NOT be drained on the success path (redundant drain would read after EOF)")
	require.Equal(t, 1, closes, "single-point close: Close MUST run exactly once")
}

// TestMiddleware_TruncatedBodyDrainedAndClosed pins the conservative half:
// when the truncation probe stops at limit+1 bytes, the remainder MUST still
// be drained (connection reuse, 12-perf §3.2) and the body closed exactly
// once — the drain-skip optimization MUST NOT leak beyond the EOF-proven
// success path.
func TestMiddleware_TruncatedBodyDrainedAndClosed(t *testing.T) {
	const limit = 10
	full := bytes.Repeat([]byte("x"), 36) // 36 bytes > limit
	probe := &midDrainProbeBody{r: bytes.NewReader(full)}

	c := New()
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.SetResponseBodyLimit(limit)
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusOK, "text/plain", probe, int64(len(full))), nil
	})

	resp, err := c.R().Get("/")
	require.NoError(t, err, "truncation is NOT an error (§5.3: truncate and report)")
	require.True(t, resp.Truncated(), "precondition: the fixture really truncates")

	afterEOF, closes, bytesRead := probe.stats()
	require.Equal(t, int64(len(full)), bytesRead,
		"the drain MUST consume the remainder past the limit+1 probe (connection reuse)")
	require.Equal(t, 0, afterEOF, "the full read ends on EOF, so no read happens past it")
	require.Equal(t, 1, closes, "single-point close: Close MUST run exactly once")
}

// TestMiddleware_FailurePathDrainsBeforeReturn pins the synchronous drain on
// the buffering-failure path: when ReadFrom surfaces a read error, the engine
// drains and closes BEFORE the return value travels to the caller
// (cleanup-precedes-notification, 12-perf §3.1) — the drain's retry read
// (afterFail) proves drainAndClose really ran, not just Close.
func TestMiddleware_FailurePathDrainsBeforeReturn(t *testing.T) {
	probe := &midDrainFailBody{
		firstRead: []byte("parti"),
		failErr:   errors.New("wire reset mid-body"),
	}

	c := New()
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		// ContentLength -1 (chunked-style unknown) so the buffer step reads
		// instead of taking the CL==0 fast path.
		return midStubResponse(req, http.StatusOK, "application/json", probe, -1), nil
	})

	resp, err := c.R().Get("/broken")
	require.Error(t, err, "a mid-body read failure MUST surface as an error")
	require.NotNil(t, resp)

	probe.mu.Lock()
	afterFail, closes := probe.afterFail, probe.closes
	probe.mu.Unlock()
	require.GreaterOrEqual(t, afterFail, 1,
		"the synchronous drain MUST attempt to read the failed body before returning")
	require.Equal(t, 1, closes, "single-point close: Close MUST run exactly once")
}

// TestMiddleware_SetErrorOnNon2xx_EnginePath covers the engine-level contract
// that complements the Client-level T-98/T-99 (delivered in M1-11): with
// errorOnNon2xx enabled a non-2xx response returns a non-nil error while the
// Response stays authoritative for the status, and the status error is NOT
// stored in Response.err (response.go contract; 11-api §2.2).
func TestMiddleware_SetErrorOnNon2xx_EnginePath(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	midCloseIdleConns(t)
	c := newTestClient(t, srv).SetErrorOnNon2xx(true)

	resp, err := c.R().Get("/missing")
	require.Error(t, err, "errorOnNon2xx: a non-2xx MUST return an error (T-98)")
	require.NotNil(t, resp)
	require.True(t, resp.IsError(), "the Response stays authoritative for the status")
	require.Equal(t, http.StatusNotFound, resp.StatusCode())
	require.Nil(t, resp.err, "the HTTP status error MUST NOT be stored in Response.err (response.go contract)")
}

// TestMiddleware_BufferResponseBody_ContentLength covers the observable part of
// the Content-Length-driven preallocation semantics (12-perf §6.2 rule 9): a
// known-empty body (ContentLength==0) skips buffering and reads nil, while a
// known or unknown (-1) length buffers the full body.
func TestMiddleware_BufferResponseBody_ContentLength(t *testing.T) {
	tests := []struct {
		name          string
		contentLength int64
		body          string
		want          []byte
	}{
		{name: "known empty skips buffering", contentLength: 0, body: "ignored-bytes", want: nil},
		{name: "known length buffers fully", contentLength: 5, body: "hello", want: []byte("hello")},
		{name: "unknown length buffers fully", contentLength: -1, body: "chunked-data", want: []byte("chunked-data")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := &http.Response{
				ContentLength: tt.contentLength,
				Body:          io.NopCloser(strings.NewReader(tt.body)),
			}
			got, err := bufferResponseBody(raw, 0)
			require.NoError(t, err)
			if tt.want == nil {
				require.Nil(t, got, "ContentLength==0 MUST skip buffering and read nil (12-perf §6.2 rule 9)")
				return
			}
			require.Equal(t, tt.want, got)
		})
	}
}

// === M1-G coverage wave: helpers (mid* prefix, C-12) ===

// midPlainReader wraps an io.Reader without exposing a sniffable concrete
// type, so net/http can neither derive a ContentLength nor build a GetBody
// snapshot from it: the request goes on the wire with unknown length, which
// is the documented streaming-body contract (11-api §3.2).
type midPlainReader struct {
	r io.Reader
}

// Read implements io.Reader by delegating to the wrapped reader.
func (p midPlainReader) Read(b []byte) (int, error) { return p.r.Read(b) }

// errMidReadBoom is the sentinel returned by midErrReader (fault injection,
// 14-testing §4.2).
var errMidReadBoom = errors.New("mid: body read boom")

// midErrReader always fails Read with errMidReadBoom, simulating a response
// body that breaks mid-read (14-testing §4.2).
type midErrReader struct{}

// Read implements io.Reader and always returns errMidReadBoom.
func (midErrReader) Read([]byte) (int, error) { return 0, errMidReadBoom }

// midLogSink is a minimal logr.LogSink so same-package tests can assign
// Client.logger a non-discard logger (logr.Discard().IsZero() is true, so a
// default client never takes the logger-injection arm). It records nothing;
// identity comparison via Logger.GetSink is the assertion surface. This
// M1-era helper predates SetLogger (landed in M3-04) and assigns the field
// directly.
type midLogSink struct{}

// Init implements logr.LogSink.
func (midLogSink) Init(logr.RuntimeInfo) {}

// Enabled implements logr.LogSink.
func (midLogSink) Enabled(int) bool { return false }

// Info implements logr.LogSink.
func (midLogSink) Info(int, string, ...any) {}

// Error implements logr.LogSink.
func (midLogSink) Error(error, string, ...any) {}

// WithValues implements logr.LogSink.
func (s midLogSink) WithValues(...any) logr.LogSink { return s }

// WithName implements logr.LogSink.
func (s midLogSink) WithName(string) logr.LogSink { return s }

// === M1-G coverage wave: engine branch tests ===

// TestMiddleware_Execute_ClosedClient covers the fail-fast arm of the engine
// entry (11-api §2.5: requests issued after Close return ErrClientClosed).
// Close (landed in M3-04) flips the authoritative atomic closed flag; the
// test flips the flag directly to isolate the engine arm. The Response is
// built via newResponse without a raw response: every getter safely reports
// zero values (A2, contract C-01) and nothing is dispatched.
func TestMiddleware_Execute_ClosedClient(t *testing.T) {
	c := New()
	transportCalled := false
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		transportCalled = true
		return nil, errMidReadBoom // MUST never be reached
	})
	c.closed.Store(true)

	resp, err := c.R().Get("/after-close")

	require.ErrorIs(t, err, ErrClientClosed, "requests after Close MUST fail with ErrClientClosed (11-api §2.5)")
	require.False(t, transportCalled, "a closed client MUST NOT dispatch the request")
	require.NotNil(t, resp, "engine-level failures still return a Response (C-01)")
	require.Equal(t, 0, resp.StatusCode(), "no raw response was received: getters report zero values (A2)")
	require.True(t, resp.IsError(), "a zero-value Response reads as erroneous (response.go, T-147)")
	require.Nil(t, resp.RawResponse())
	require.Nil(t, resp.Bytes())
	require.True(t, resp.ReceivedAt().IsZero())
}

// TestMiddleware_Execute_EncodeLookupMiss covers the encoding-stage
// short-circuit (HK-008, 11-api §6 C3; the engine-level face of T-124): a
// pending body under an unregistered Content-Type returns a NotFound
// *CodecError, the request is never sent, and the Response reports zero
// values (C-01/A2).
func TestMiddleware_Execute_EncodeLookupMiss(t *testing.T) {
	c := New()
	transportCalled := false
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		transportCalled = true
		return nil, errMidReadBoom
	})

	resp, err := c.R().
		SetHeader("Content-Type", "text/csv").
		SetBody(map[string]any{"a": 1}).
		Execute(http.MethodPost, "/encode-miss")

	require.Error(t, err)
	var ce *CodecError
	require.True(t, errors.As(err, &ce), "a registry miss MUST surface as *CodecError (C3)")
	require.Equal(t, "encode", ce.Op)
	require.Equal(t, "text/csv", ce.ContentType)
	require.True(t, ce.NotFound, "an unregistered Content-Type is a lookup miss, never a silent fallback")
	require.False(t, ce.Panicked)
	require.ErrorIs(t, err, ErrCodecNotFound)
	require.False(t, transportCalled, "the engine MUST short-circuit before anything is sent")
	require.NotNil(t, resp)
	require.Equal(t, 0, resp.StatusCode())
	require.Nil(t, resp.RawResponse())
}

// TestMiddleware_Execute_EncodeCodecFailure covers the encode-failure wrap
// (HK-008, 11-api §7.4 wrap rules 1/3): a codec error returns as
// *CodecError{Op:"encode"} carrying the raw error in Err (errors.Is chain
// preserved) and the normalized — lower-cased, parameter-stripped — key as
// ContentType (11-api §6 C1/C2, error_codec.go field contract).
func TestMiddleware_Execute_EncodeCodecFailure(t *testing.T) {
	errCodecBoom := errors.New("mid: encoder boom")
	c := New()
	c.SetEncoder("application/x-boom", EncoderFunc(func(w io.Writer, v any) error {
		return errCodecBoom
	}))
	transportCalled := false
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		transportCalled = true
		return nil, errMidReadBoom
	})

	resp, err := c.R().
		SetHeader("Content-Type", "Application/X-Boom; charset=utf-8").
		SetBody(map[string]string{"k": "v"}).
		Execute(http.MethodPost, "/encode-boom")

	require.Error(t, err)
	var ce *CodecError
	require.True(t, errors.As(err, &ce))
	require.Equal(t, "encode", ce.Op)
	require.Equal(t, "application/x-boom", ce.ContentType, "ContentType carries the normalized lookup key")
	require.False(t, ce.NotFound)
	require.False(t, ce.Panicked)
	require.ErrorIs(t, err, errCodecBoom, "the raw codec error MUST stay in the errors.Is chain")
	require.False(t, transportCalled, "an encode failure MUST short-circuit before dispatch")
	require.NotNil(t, resp)
	require.Equal(t, 0, resp.StatusCode())
}

// TestMiddleware_Execute_BodyStreamPassthrough covers the streaming arm of
// the build stage (11-api §3.2): a SetBodyStream body is sent as-is without
// buffering. midPlainReader hides the concrete reader type, so net/http
// cannot derive a length: the request goes out with unknown ContentLength
// (chunked on the wire) and no GetBody snapshot (non-replayable).
func TestMiddleware_Execute_BodyStreamPassthrough(t *testing.T) {
	var gotBody string
	var gotLength int64
	var gotGetBody bool
	respBody := &trackingReadCloser{Reader: strings.NewReader("")}

	c := New()
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		b, _ := io.ReadAll(req.Body)
		gotBody = string(b)
		gotLength = req.ContentLength
		gotGetBody = req.GetBody != nil
		return midStubResponse(req, http.StatusOK, "", respBody, 0), nil
	})

	resp, err := c.R().
		SetBodyStream(midPlainReader{r: strings.NewReader("streamed-payload")}).
		Execute(http.MethodPost, "/stream")

	require.NoError(t, err)
	require.True(t, resp.IsSuccess())
	require.Equal(t, "streamed-payload", gotBody, "the stream MUST be sent as-is (11-api §3.2)")
	require.Equal(t, int64(0), gotLength, "a streaming body has no knowable length: 0 → chunked (11-api §3.2)")
	require.False(t, gotGetBody, "a plain stream is non-replayable: no GetBody snapshot")
	require.True(t, respBody.closed.Load(), "the response body is still closed by the engine (12-perf §3.1)")
}

// TestMiddleware_Execute_RequestBuildError covers the
// http.NewRequestWithContext failure path (contract C-01): an invalid method
// is rejected at build time — before any dispatch — and returns an
// engine-level error alongside a zero-value Response (A2).
func TestMiddleware_Execute_RequestBuildError(t *testing.T) {
	c := New()
	transportCalled := false
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		transportCalled = true
		return nil, errMidReadBoom
	})

	resp, err := c.R().Execute("INVALID METHOD", "/build-error")

	require.Error(t, err, "an invalid HTTP method MUST fail the build stage")
	require.False(t, transportCalled, "a build failure MUST short-circuit before dispatch")
	require.NotNil(t, resp)
	require.Equal(t, 0, resp.StatusCode())
	require.Nil(t, resp.RawResponse())
	require.Nil(t, resp.Bytes())
}

// TestMiddleware_Execute_CookiesMerged covers the cookie build stage (11-api
// §2.2/§3.1): client-level default cookies and request-level cookies are
// both attached to the outgoing request.
func TestMiddleware_Execute_CookiesMerged(t *testing.T) {
	var captured []*http.Cookie

	c := New()
	c.SetCookie(&http.Cookie{Name: "clientck", Value: "cv"})
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		captured = req.Cookies()
		return midStubResponse(req, http.StatusOK, "", &trackingReadCloser{Reader: strings.NewReader("")}, 0), nil
	})

	_, err := c.R().
		SetCookie(&http.Cookie{Name: "reqck", Value: "rv"}).
		Get("/cookies")

	require.NoError(t, err)
	require.Len(t, captured, 2, "client-level and request-level cookies MUST both be sent")
	names := make([]string, 0, len(captured))
	values := make([]string, 0, len(captured))
	for _, ck := range captured {
		names = append(names, ck.Name)
		values = append(values, ck.Value)
	}
	require.ElementsMatch(t, []string{"clientck", "reqck"}, names)
	require.ElementsMatch(t, []string{"cv", "rv"}, values)
}

// TestMiddleware_Execute_ResponseBodyReadError covers the buffering failure
// path (12-perf §3.1): a body that breaks mid-read surfaces the raw read
// error as an engine-level error (C-01), the buffered payload stays nil, and
// the single deferred cleanup point still closes the body exactly once
// (contract C-08).
func TestMiddleware_Execute_ResponseBodyReadError(t *testing.T) {
	trc := &trackingReadCloser{Reader: midErrReader{}}

	c := New()
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusOK, "application/json", trc, 5), nil
	})

	resp, err := c.R().Get("/read-fail")

	require.ErrorIs(t, err, errMidReadBoom, "the raw body read error MUST surface (C-01)")
	require.NotNil(t, resp)
	require.NotNil(t, resp.RawResponse(), "a response was received before the read failed")
	require.Nil(t, resp.Bytes(), "no payload may be exposed from a failed buffering")
	require.True(t, trc.closed.Load(), "body MUST be closed on the buffering-failure path (12-perf §3.1)")
	require.Equal(t, int32(1), trc.closeCount.Load(), "single-point close: Close MUST run exactly once")
}

// TestMiddleware_Execute_ErrorDecodeFailure covers the non-2xx decode branch
// (HK-009, C4: decoding is never skipped silently): when the SetError target
// cannot be decoded from an error response, the failure surfaces as
// *CodecError{Op:"decode"} and the engine resets the slot so resp.Error()
// reads nil (response.go Error() contract). errorOnNon2xx stays off, so the
// decode error is the only error returned.
func TestMiddleware_Execute_ErrorDecodeFailure(t *testing.T) {
	body := []byte(`not valid json`)
	trc := &trackingReadCloser{Reader: bytes.NewReader(body)}

	c := New()
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusInternalServerError, "application/json", trc, int64(len(body))), nil
	})

	var errTarget struct {
		Message string `json:"message"`
	}
	resp, err := c.R().SetError(&errTarget).Get("/error-decode-fail")

	require.Error(t, err, "an error-body decode failure MUST surface (C4)")
	var ce *CodecError
	require.True(t, errors.As(err, &ce))
	require.Equal(t, "decode", ce.Op)
	require.False(t, ce.NotFound)
	require.NotNil(t, resp)
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode(), "the Response stays authoritative for the status")
	require.Nil(t, resp.Error(), "on decode failure the engine resets the slot so Error() reads nil (response.go contract)")
	require.True(t, trc.closed.Load(), "single-point close still owns the body (12-perf §3.1)")
	require.Equal(t, int32(1), trc.closeCount.Load())
}

// TestMiddleware_DecodeFinalResponse_NilGuard covers the defensive guard arm of
// decodeFinalResponse (P1-2): a nil *Response or a Response with no underlying
// rawResponse returns nil without touching any decode state. The post-loop call
// site in execute only reaches decode when err == nil (which implies a received
// response), so this arm is unreachable through the public API; it is pinned
// directly to keep the guard honest.
func TestMiddleware_DecodeFinalResponse_NilGuard(t *testing.T) {
	c := New()
	r := c.R()

	// resp with a nil rawResponse (engine-failure placeholder shape).
	placeholder := newResponse(r, nil, nil, time.Time{}, nil)
	require.NoError(t, c.decodeFinalResponse(context.Background(), r, placeholder),
		"a response with no rawResponse decodes to nil (guard arm)")
	require.False(t, placeholder.decoded, "the guard arm MUST NOT set decoded")
	require.False(t, placeholder.decodeSkipped, "the guard arm MUST NOT set decodeSkipped")

	// A nil *Response is equally safe.
	require.NoError(t, c.decodeFinalResponse(context.Background(), r, nil),
		"a nil *Response decodes to nil (guard arm)")
}

// TestMiddleware_BufferResponseBody_LimitAndCap extends the ContentLength
// table with the limit and preallocation-cap semantics (T-101, 12-perf §6.2
// rule 9): an unknown (-1) length under a limit buffers at most limit bytes,
// a declared length beyond the 1 MiB cap never drives the upfront allocation
// (the buffer starts at the cap and grows amortized while the body actually
// arrives), and a failing body reader surfaces its error with a nil buffer.
func TestMiddleware_BufferResponseBody_LimitAndCap(t *testing.T) {
	t.Run("unknown length truncates to limit", func(t *testing.T) {
		raw := &http.Response{
			ContentLength: -1,
			Body:          io.NopCloser(strings.NewReader("0123456789abcdef")),
		}
		got, err := bufferResponseBody(raw, 8)
		require.NoError(t, err)
		require.Equal(t, []byte("01234567"), got, "the limit truncates the buffered payload (T-101)")
	})

	t.Run("declared length beyond cap buffers fully", func(t *testing.T) {
		raw := &http.Response{
			ContentLength: 2 * maxResponseBodyPrealloc,
			Body:          io.NopCloser(strings.NewReader("small")),
		}
		got, err := bufferResponseBody(raw, 0)
		require.NoError(t, err)
		require.Equal(t, []byte("small"), got,
			"an untrusted Content-Length bounds preallocation only, never the actual read (12-perf §6.2 rule 9)")
	})

	t.Run("read error surfaces with nil buffer", func(t *testing.T) {
		raw := &http.Response{
			ContentLength: 5,
			Body:          io.NopCloser(midErrReader{}),
		}
		got, err := bufferResponseBody(raw, 0)
		require.ErrorIs(t, err, errMidReadBoom)
		require.Nil(t, got)
	})
}

// TestMiddleware_DecodeBody_Errors covers the decode routing failures at the
// unit level (HK-009, 11-api §6 C4 / §7.4): an unregistered or unparsable
// Content-Type returns a NotFound *CodecError{Op:"decode"} (never a silent
// skip), and a codec failure wraps the raw error under the normalized key.
func TestMiddleware_DecodeBody_Errors(t *testing.T) {
	c := New()

	t.Run("registry miss", func(t *testing.T) {
		var target map[string]any
		err := c.decodeBody("text/csv", []byte("a,b"), &target)

		var ce *CodecError
		require.True(t, errors.As(err, &ce))
		require.Equal(t, "decode", ce.Op)
		require.Equal(t, "text/csv", ce.ContentType)
		require.True(t, ce.NotFound, "a missing decoder MUST short-circuit, never skip silently (C4)")
		require.ErrorIs(t, err, ErrCodecNotFound)
	})

	t.Run("unparsable content type keeps raw input", func(t *testing.T) {
		var target map[string]any
		err := c.decodeBody(`application/json; charset="unterminated`, []byte("{}"), &target)

		var ce *CodecError
		require.True(t, errors.As(err, &ce))
		require.True(t, ce.NotFound)
		require.Equal(t, `application/json; charset="unterminated`, ce.ContentType,
			"a parse failure keeps the raw input as debugging context (C-02)")
	})

	t.Run("codec failure wraps raw error", func(t *testing.T) {
		var target map[string]any
		err := c.decodeBody("application/json", []byte("not json"), &target)

		var ce *CodecError
		require.True(t, errors.As(err, &ce))
		require.Equal(t, "decode", ce.Op)
		require.Equal(t, "application/json", ce.ContentType, "ContentType carries the normalized key")
		require.False(t, ce.NotFound)
		require.Error(t, ce.Err, "the raw codec error stays accessible via Err/Unwrap")
	})

	t.Run("trailing garbage rejected by the O6 fast path", func(t *testing.T) {
		// O6 ruling: decodeBody routes "application/json" through the built-in
		// jsonDecoder's DecodeBytes (json.Unmarshal), which is STRICTER than
		// the historical Reader path — a single valid document followed by
		// trailing content is a parse error, wrapped as *CodecError (not a
		// registry miss). This pins the engine-level behavior of the semantic
		// change so it can never silently drift back to the lenient Decode.
		var target map[string]any
		err := c.decodeBody("application/json", []byte(`{"name":"gopher"} garbage`), &target)

		var ce *CodecError
		require.True(t, errors.As(err, &ce), "trailing garbage MUST surface as *CodecError (C4)")
		require.Equal(t, "decode", ce.Op)
		require.Equal(t, "application/json", ce.ContentType)
		require.False(t, ce.NotFound, "the decoder IS registered — this is a parse failure, not a miss")
		require.Error(t, ce.Err)
		require.Contains(t, ce.Err.Error(), "after top-level value",
			"the wrapped error must be the json.Unmarshal trailing-content diagnostic")
	})

	t.Run("valid document decodes through the fast path", func(t *testing.T) {
		// Positive control for the O6 fast path: a well-formed document still
		// decodes cleanly through DecodeBytes (the if-branch of decodeBody).
		var target map[string]any
		require.NoError(t, c.decodeBody("application/json", []byte(`{"name":"gopher"}`), &target))
		require.Equal(t, "gopher", target["name"])
	})
}

// TestMiddleware_InjectRequestValues_Logger covers the logger arm of the D-21
// conditional injection (11-api §8.1/§8.2): a configured (non-discard) logger
// is injected via logr.NewContext, so LoggerFromContext — and third-party
// code reading logr.FromContext — observes the very same logger. Client.logger
// is assigned directly: this M1-era test predates SetLogger (landed in
// M3-04).
func TestMiddleware_InjectRequestValues_Logger(t *testing.T) {
	sink := midLogSink{}
	c := New()
	c.logger = logr.New(sink) // non-zero: logr.Discard().IsZero() == true

	ctx := injectRequestValues(context.Background(), c)

	got := LoggerFromContext(ctx)
	require.False(t, got.IsZero(), "the configured logger MUST be injected (11-api §8.2)")
	require.Equal(t, sink, got.GetSink(), "the injected logger MUST be the client logger")
	require.NotEmpty(t, RequestIDFromContext(ctx), "T-161: the request ID is non-empty when injection is enabled")
	require.False(t, StartedAtFromContext(ctx).IsZero(), "T-163: the start time is injected")
	require.Equal(t, "", ClientNameFromContext(ctx),
		"an unnamed client injects no name (per-value zero-cost omission, §8.2)")
}

// TestMiddleware_AppendQuery_EmptyEncoded covers the degenerate merge result
// (appendQuery contract: with no parameters u is returned unchanged, B1
// budget): parameter maps whose encoding is empty (keys without values) leave
// u unchanged — no dangling "?" or "&" separator is appended.
func TestMiddleware_AppendQuery_EmptyEncoded(t *testing.T) {
	tests := []struct {
		name         string
		u            string
		clientParams url.Values
		reqParams    url.Values
	}{
		{name: "client-only empty values", u: "http://x/p", clientParams: url.Values{"a": {}}, reqParams: nil},
		{name: "both sides empty values", u: "http://x/p?a=1", clientParams: url.Values{"b": {}}, reqParams: url.Values{"c": {}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.u, appendQuery(tt.u, tt.clientParams, tt.reqParams),
				"an empty encoding MUST return u unchanged (no dangling separator)")
		})
	}
}

// midP22TrackingStream is a minimal io.ReadCloser that records Close calls —
// the P2-2 probe for the SetBodyStream ownership contract (testutil's
// trackingReadCloser is Reader-embedding based; this form keeps the intent
// explicit inside the file's mid* prefix).
type midP22TrackingStream struct {
	closed atomic.Bool
}

// Read returns EOF: the build failure happens before any byte is consumed.
func (s *midP22TrackingStream) Read([]byte) (int, error) { return 0, io.EOF }

// Close records the call.
func (s *midP22TrackingStream) Close() error {
	s.closed.Store(true)
	return nil
}

// TestMiddleware_NewRequestFailure_ClosesPendingStream is the P2-2 regression
// (L5 code-quality report P2-2): once an attempt has started, close ownership
// of a SetBodyStream reader belongs to the engine (request_body.go contract,
// hook spec §5.4.3 "短路未发送"). When http.NewRequestWithContext fails — here
// an unparsable URL — the pending stream MUST be closed exactly like the
// multipart pipe always was; the former multipart-only cleanup branch leaked
// the user's reader (possibly an open file) on this path.
func TestMiddleware_NewRequestFailure_ClosesPendingStream(t *testing.T) {
	c := New() // no server: the attempt MUST fail in the build stage
	stream := &midP22TrackingStream{}

	resp, err := c.R().SetBodyStream(stream).Execute(http.MethodGet, "://mid-p22-invalid")
	require.Error(t, err, "the unparsable URL MUST fail the attempt")
	require.NotNil(t, resp, "engine failures still return a Response (contract C-01)")
	require.True(t, stream.closed.Load(),
		"the engine MUST close the pending stream when NewRequestWithContext fails (P2-2)")
}

// TestMiddleware_NewRequestFailure_ClosesMultipartPipe pins that the P2-2
// unification (closePendingRequestBody covering BOTH the user stream and the
// multipart pipe) keeps the former explicit multipart behavior: on a build
// failure the engine-owned pipe read end is closed, unblocking the writer
// goroutine (request_multipart.go ownership contract, goleak-clean).
func TestMiddleware_NewRequestFailure_ClosesMultipartPipe(t *testing.T) {
	c := New()

	resp, err := c.R().
		SetFileFromReader("f", "p22.txt", strings.NewReader("multipart-payload")).
		Execute(http.MethodPost, "://mid-p22-multipart-invalid")
	require.Error(t, err)
	require.NotNil(t, resp)
	// The pipe reader installed at build time is closed via the same helper;
	// had it stayed open, the writer goroutine would park forever — assert
	// the goroutine table is already back at the baseline (goleak).
	goleak.VerifyNone(t)
}

// ---------------------------------------------------------------------------
// batch-C minor fixes (2026-12-03 ERC audit): C1 dual-slot Result() leak on
// non-2xx, C2 honest DecodeSkipped on the errorOnNon2xx short-circuit,
// C3 fragment-aware query append, C5 userinfo redaction at the log seam.
// ---------------------------------------------------------------------------

// TestMiddleware_Non2xxDualSlots_ResultReadsNil is the batch-C C1 pin (11-api
// §4.3): on a non-2xx response with BOTH decode slots bound, the error slot
// decodes while the result slot MUST read nil — before the fix the
// resp.decoded gate opened by the successful error decode exposed the
// never-decoded SetResult pointer (V6 audit probe: Result() returned a non-nil
// pointer nothing was ever decoded into).
func TestMiddleware_Non2xxDualSlots_ResultReadsNil(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"msg":"nope"}`))
	})
	midCloseIdleConns(t)
	c := newTestClient(t, srv)

	var res struct {
		Value string `json:"value"`
	}
	var errTarget struct {
		Msg string `json:"msg"`
	}
	resp, err := c.R().SetResult(&res).SetError(&errTarget).Get("/c1-dual")
	require.NoError(t, err, "errorOnNon2xx is off: a 4xx is not an engine error (C-01)")
	require.NotNil(t, resp)

	require.NotNil(t, resp.Error(), "the error slot decodes on non-2xx (hook spec §6.3.5)")
	require.Same(t, &errTarget, resp.Error())
	require.Equal(t, "nope", errTarget.Msg, "the error body reached the bound target")
	require.Nil(t, resp.Result(),
		"the result slot was never decoded on non-2xx: Result() MUST read nil (batch-C C1, 11-api §4.3)")
	require.Empty(t, res.Value, "nothing was ever decoded into the result target")
}

// TestMiddleware_Non2xxSingleResultSlot_ReadsNil pins the pre-existing
// single-binding semantics the batch-C C1 slot reset MUST NOT change:
// SetResult alone on a non-2xx response decodes nothing — Result() reads nil
// and the skipped decode is reported (no slot is bound for the status class,
// hook spec §6.3.5 / §4.1.1 HK-009 "未绑定目标").
func TestMiddleware_Non2xxSingleResultSlot_ReadsNil(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"value":"v"}`))
	})
	midCloseIdleConns(t)
	c := newTestClient(t, srv)

	var res struct {
		Value string `json:"value"`
	}
	resp, err := c.R().SetResult(&res).Get("/c1-single")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Nil(t, resp.Result(), "non-2xx never decodes into the result slot (11-api §4.3)")
	require.True(t, resp.DecodeSkipped(),
		"no slot is bound for the status class → the decode is skipped and reported (hook spec §6.3.5)")
	require.Empty(t, res.Value)
	require.Nil(t, resp.Error())
}

// TestMiddleware_ErrorOnNon2xx_DecodeSkippedIsHonest is the batch-C C2 pin
// (Orchestrator ruling 2026-12-03): hook spec §5.1.2 step 14a keeps the
// SetErrorOnNon2xx short-circuit BEFORE the decode — the status error, the
// empty SetError slot and the absent HK-011 dispatch are SPECIFIED behavior
// and stay untouched — but the skipped decode MUST be reported honestly:
// DecodeSkipped() reads true on the short-circuit path (HK-011 contract, spec
// §4.1.1: DecodeSkipped==true ⇔ HK-011 never fires). Before the fix it read
// false even though HK-009 never ran (V9 audit probe). The control arm pins
// the unchanged non-short-circuit semantics.
func TestMiddleware_ErrorOnNon2xx_DecodeSkippedIsHonest(t *testing.T) {
	notFoundJSON := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"msg":"nope"}`))
	}

	t.Run("short-circuit reports skipped", func(t *testing.T) {
		srv := newTestServer(t, notFoundJSON)
		midCloseIdleConns(t)
		c := newTestClient(t, srv).SetErrorOnNon2xx(true)

		var errTarget struct {
			Msg string `json:"msg"`
		}
		resp, err := c.R().SetError(&errTarget).Get("/c2-short")
		require.Error(t, err, "errorOnNon2xx: a non-2xx MUST return the status error (T-98)")
		require.NotNil(t, resp)
		require.Equal(t, http.StatusNotFound, resp.StatusCode(),
			"the Response stays authoritative for the status")
		require.Nil(t, resp.Error(),
			"step 14a short-circuits the decode: the SetError slot stays empty (specified order, hook spec §5.1.2)")
		require.Empty(t, errTarget.Msg, "nothing was decoded into the error target")
		require.True(t, resp.DecodeSkipped(),
			"the short-circuited decode MUST be reported honestly (batch-C C2, HK-011 contract §4.1.1)")
		require.Nil(t, resp.Result())
	})

	t.Run("control: no short-circuit decodes normally", func(t *testing.T) {
		srv := newTestServer(t, notFoundJSON)
		midCloseIdleConns(t)
		c := newTestClient(t, srv) // errorOnNon2xx stays off

		var errTarget struct {
			Msg string `json:"msg"`
		}
		resp, err := c.R().SetError(&errTarget).Get("/c2-control")
		require.NoError(t, err, "errorOnNon2xx off: a 4xx is not an engine error (T-99)")
		require.NotNil(t, resp)
		require.NotNil(t, resp.Error(), "the error slot decodes on the non-short-circuit path")
		require.Same(t, &errTarget, resp.Error())
		require.Equal(t, "nope", errTarget.Msg)
		require.False(t, resp.DecodeSkipped(), "a decode that ran MUST NOT report skipped")
	})
}

// TestMiddleware_QueryParamWithFragment is the batch-C C3 end-to-end pin
// (RFC 3986 §3.5): a target URL carrying a fragment MUST still deliver
// SetQueryParam values as the real wire query — before the fix appendQuery
// appended after "#frag", silently swallowing the parameters into the
// fragment (server-side RawQuery stayed empty; ERC arch-audit probe).
func TestMiddleware_QueryParamWithFragment(t *testing.T) {
	var mu sync.Mutex
	gotQuery, gotPath := "", ""
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotQuery = r.URL.RawQuery
		gotPath = r.URL.Path
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	midCloseIdleConns(t)
	c := newTestClient(t, srv)

	resp, err := c.R().SetQueryParam("a", "1").Get("/p#frag")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, "a=1", gotQuery,
		"the parameter MUST reach the server as the real query, not inside the fragment (batch-C C3)")
	require.Equal(t, "/p", gotPath, "the fragment never travels on the wire; the path stays clean")
}

// TestMiddleware_FinalRequestURL_UserinfoRedacted pins both arms of the
// batch-C C5 fix at the log-rendering seam (13-obs §2.5): URL userinfo
// credentials MUST NOT reach the url field of the V(1)/Error log lines —
// neither from the built wire request nor from the pre-build resolved target
// URL. A userinfo-free URL renders byte-identical (zero-change regression).
func TestMiddleware_FinalRequestURL_UserinfoRedacted(t *testing.T) {
	c := New().SetBaseURL("http://c5user:c5pass@api.example.com")
	r := c.R()
	r.url = "/users"
	require.Equal(t, "http://<redacted>:<redacted>@api.example.com/users", finalRequestURL(r),
		"the pre-build fallback arm masks userinfo (batch-C C5)")

	r.rawRequest = httptest.NewRequest(http.MethodGet, "http://c5user:c5pass@wire.example/built?q=1", nil)
	require.Equal(t, "http://<redacted>:<redacted>@wire.example/built?q=1", finalRequestURL(r),
		"the built wire URL masks userinfo (13-obs §2.5)")

	plain := New().SetBaseURL("http://api.example.com")
	pr := plain.R()
	pr.url = "/users"
	require.Equal(t, "http://api.example.com/users", finalRequestURL(pr),
		"a userinfo-free URL renders byte-identical (zero-change regression)")
}
