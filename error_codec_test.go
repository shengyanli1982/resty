package resty

// Error-model completion + codec exception tests (M2-14).
//
// Assertion SSOT (never reverse-engineered from the implementation):
//   - hook spec §4.3.4 (*HookError), §4.3.5 (*CodecError), §4.3.3 (error
//     propagation table), §9.1 T-33, §9.1.2 category 3 (T-74~T-78)
//   - docs/design/14-testing-strategy.md §3.2.3 (T-128~T-130), §3.2.6
//     (T-154~T-156), §4.2 (fault injection), Key Finding 5 (Windows
//     net.Conn counting degradation)
//   - docs/design/11-api-design.md §7.3 (structured error types), §7.4
//     (wrap rules)
//
// T-155 (*CodecError fields on a decoder miss) is already covered by
// TestError_CodecError_Fields (error_test.go, M1-10); its engine-level face
// is re-asserted here through T-74. Test file placement follows the M2-14
// task card (T-74~T-78 land here, not in codec_test.go).
//
// Helpers in this file carry the errc* prefix and are confined here so the
// parallel same-package test waves never collide (C-12).

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// errcReleaseIdleConns sweeps the GLOBAL http.DefaultTransport idle pool so
// the package-wide goleak guard (leak_test.go, 14-testing §2.6) sees no
// leftover transport goroutines from stdlib/fallback transports. P2-11 note:
// New() clients pool on their own private clone, released via newTestClient's
// t.Cleanup(c.Close) or an explicit Close in the test body.
func errcReleaseIdleConns(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		http.DefaultTransport.(*http.Transport).CloseIdleConnections()
	})
}

// TestHookError_Unwrap is T-33 (hook spec §9.1, §4.3.4): when HK-001 returns
// a sentinel error, errors.Is(doErr, sentinelErr) MUST be true — Unwrap()
// MUST return the original error so the errors.Is chain stays usable through
// the *HookError wrap.
func TestHookError_Unwrap(t *testing.T) {
	errSentinel := errors.New("t33-sentinel")
	transportCalled := false

	c := New()
	c.OnBeforeRequest(func(context.Context, *Request) error { return errSentinel })
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		transportCalled = true
		return nil, errors.New("MUST NOT be reached: HK-001 short-circuits before dispatch")
	})

	_, doErr := c.R().Get("/t33")
	require.Error(t, doErr)
	require.True(t, errors.Is(doErr, errSentinel),
		"errors.Is(doErr, sentinelErr) MUST be true when HK-001 returned sentinelErr (T-33)")

	var hookErr *HookError
	require.True(t, errors.As(doErr, &hookErr), "the short-circuit error is wrapped as *HookError (§4.3.3)")
	require.Same(t, errSentinel, hookErr.Unwrap(), "Unwrap() MUST return the original error (§4.3.4)")
	require.False(t, transportCalled, "the short-circuit happens before the request is sent (§4.3.3)")
}

// TestError_HookError_Fields is T-154 (14-testing §3.2.6; 11-api §7.3):
// HK-001[2] returning an error MUST surface as
// *HookError{HookID:"HK-001", Index:2, Level:"client", Panicked:false,
// Err:sentinel}, with HookName rendering the hook and Error() carrying the
// structured context.
func TestError_HookError_Fields(t *testing.T) {
	errSentinel := errors.New("t154-sentinel")
	transportCalled := false

	c := New()
	c.OnBeforeRequest(func(context.Context, *Request) error { return nil })
	c.OnBeforeRequest(func(context.Context, *Request) error { return nil })
	c.OnBeforeRequest(func(context.Context, *Request) error { return errSentinel }) // index 2
	c.baseTransport = nil                                                           // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		transportCalled = true
		return nil, errors.New("MUST NOT be reached")
	})

	_, err := c.R().Get("/t154")
	require.Error(t, err)

	var hookErr *HookError
	require.True(t, errors.As(err, &hookErr), "the HK-001 short-circuit MUST wrap as *HookError (11-api §7.4 rule 2)")
	require.Equal(t, "HK-001", hookErr.HookID)
	require.Equal(t, "OnBeforeRequest", hookErr.HookName, "HookName renders the hook (11-api §7.3)")
	require.Equal(t, 2, hookErr.Index, "Index is the logical global index of the failing hook (§4.3.4)")
	require.Equal(t, "client", hookErr.Level, "Level reports the registration level (11-api §7.3)")
	require.False(t, hookErr.Panicked, "a returned error is not a panic")
	require.Same(t, errSentinel, hookErr.Err, "Err carries the original hook error")
	require.Same(t, errSentinel, hookErr.Unwrap(), "Unwrap returns Err (§4.3.4)")
	require.False(t, transportCalled, "the request MUST NOT be sent (§4.3.3)")

	// Error() renders the structured context (hook name, ID, index, cause).
	msg := hookErr.Error()
	require.Contains(t, msg, hookErr.HookName)
	require.Contains(t, msg, hookErr.HookID)
	require.Contains(t, msg, errSentinel.Error())
}

// TestError_ErrRetryExhausted_Wrapped is T-156 (14-testing §3.2.6; 10-arch
// §4.7): when the retry budget is exhausted while a condition still asks for
// a retry, the returned error MUST match errors.Is(err, ErrRetryExhausted)
// and — per the %w wrap rule (11-api §7.4 rule 1) — keep the root cause
// reachable.
//
// P1-2 revision (spec basis: hook spec §5.1.2 step 14a + retry.go step 12
// cap): the ErrRetryExhausted wrap covers LOOP-generated engine errors. The
// SetErrorOnNon2xx status error is now built once in execute's tail AFTER the
// retry loop exits (§5.1.2 step 14a), so it is no longer a loop error and is
// not wrapped here — the previous mechanism (errorOnNon2xx + always-true
// condition) therefore could not exercise the wrap any more. T-156 keeps its
// intent (exhaustion ⇒ ErrRetryExhausted + reachable root cause) by driving
// the exhaustion with a transport-level engine failure, the error class the
// wrap actually applies to. (T-98/T-99 still pin the errorOnNon2xx status
// error itself; the post-loop placement is pinned by TestEventHookVoid and the
// §5.1.2 order tests.)
func TestError_ErrRetryExhausted_Wrapped(t *testing.T) {
	var hits atomic.Int32
	rootErr := errors.New("t156-transport-failure")
	c := New()
	c.SetTransport(roundTripperFunc(func(*http.Request) (*http.Response, error) {
		hits.Add(1)
		return nil, rootErr // synthetic transport: no real conn, no idle cleanup
	}))
	c.SetRetryCount(1).
		SetBackoffFunc(FixedBackoff(time.Millisecond)).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool { return true })

	_, err := c.R().Get("http://t156.invalid/probe")
	require.Error(t, err)
	require.ErrorIs(t, err, ErrRetryExhausted, "retry exhaustion MUST match ErrRetryExhausted (T-156)")
	require.ErrorIs(t, err, rootErr,
		"the root-cause transport error stays reachable through the wrap chain (11-api §7.4 rule 1)")
	require.Equal(t, int32(2), hits.Load(), "1 initial attempt + 1 retry = 2 attempts (T-09 budget semantics)")
}

// TestCodec_EncoderPanic_Recovery is T-128 (14-testing §3.2.3; hook spec
// §4.3.5, §4.3.3 HK-008 row): an encoder panic MUST be recovered — HK-006
// OnPanic fires first with the raw recovered value, the failure surfaces as
// *CodecError{Op:"encode", Panicked:true}, HK-003 fires exactly once, HK-002
// MUST NOT fire and the request MUST NOT be sent.
func TestCodec_EncoderPanic_Recovery(t *testing.T) {
	var hr hookRecorder
	var recoveredVal any
	transportCalled := false

	c := New()
	c.SetEncoder("application/json", EncoderFunc(func(io.Writer, any) error {
		panic("t128-encoder-boom")
	}))
	c.OnPanic(func(_ context.Context, _ *Request, recovered any) {
		hr.record(HookIDOnPanic, "client", 0)
		recoveredVal = recovered
	})
	c.OnError(func(context.Context, *Request, *Response, error) {
		hr.record(HookIDOnError, "client", 0)
	})
	c.OnAfterResponse(func(context.Context, *Request, *Response) error {
		hr.record(HookIDOnAfterResponse, "client", 0)
		return nil
	})
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		transportCalled = true
		return nil, errors.New("MUST NOT be reached: the encode panic short-circuits")
	})

	// Test-level guard: the engine MUST recover the codec panic itself
	// (hook spec §4.3.5). A panic reaching this recover is the contract
	// violation T-128 exists to catch; catching it here keeps the failure
	// scoped to this test instead of crashing the test binary.
	var resp *Response
	var err error
	var propagated any
	func() {
		defer func() { propagated = recover() }()
		resp, err = c.R().SetBody(map[string]any{"a": 1}).Execute(http.MethodPost, "/t128")
	}()
	require.Nil(t, propagated,
		"T-128: the engine MUST recover an encoder panic (hook spec §4.3.5); it propagated to the caller instead: %v", propagated)

	require.Error(t, err)
	var codecErr *CodecError
	require.True(t, errors.As(err, &codecErr), "the panic surfaces as *CodecError (§4.3.5)")
	require.Equal(t, "encode", codecErr.Op)
	require.True(t, codecErr.Panicked, "a recovered codec panic is flagged Panicked:true (11-api §7.3)")
	require.False(t, codecErr.NotFound)
	require.Error(t, codecErr.Err, "Err carries the wrapped panic value (§4.3.5)")
	require.Contains(t, err.Error(), "t128-encoder-boom")

	require.Equal(t, "t128-encoder-boom", recoveredVal, "HK-006 receives the raw recover() value")
	require.False(t, transportCalled, "the short-circuit happens before dispatch (§4.3.3)")
	require.Equal(t, []string{"HK-006/client/0", "HK-003/client/0"}, hr.order(),
		"HK-006 fires first (§4.3.5), then HK-003 on the final failure (§4.3.3); HK-002 MUST NOT fire")

	require.NotNil(t, resp, "engine-level failures still return a Response (C-01)")
	require.Equal(t, 0, resp.StatusCode())
}

// TestCodec_DecoderPanic_Recovery is T-129 (14-testing §3.2.3; hook spec
// §4.3.5, §4.3.3 HK-009 row, §5.1.2 step 14b): a decoder panic MUST be
// recovered — HK-006 fires with the raw value, HK-011 observes
// (result=nil, err=*CodecError{Panicked:true}), HK-003 fires once, the body
// stays buffered and the connection is released (single-point close).
func TestCodec_DecoderPanic_Recovery(t *testing.T) {
	var hr hookRecorder
	var recoveredVal any
	var afterDecodeResult any = "unset"
	var afterDecodeErr error

	body := []byte(`{"a":1}`)
	trc := &trackingReadCloser{Reader: bytes.NewReader(body)}

	c := New()
	c.SetDecoder("application/json", DecoderFunc(func(io.Reader, any) error {
		panic("t129-decoder-boom")
	}))
	c.OnAfterResponse(func(context.Context, *Request, *Response) error {
		hr.record(HookIDOnAfterResponse, "client", 0)
		return nil
	})
	c.OnAfterDecode(func(_ context.Context, _ *Request, _ *Response, result any, err error) {
		hr.record(HookIDOnAfterDecode, "client", 0)
		afterDecodeResult = result
		afterDecodeErr = err
	})
	c.OnPanic(func(_ context.Context, _ *Request, recovered any) {
		hr.record(HookIDOnPanic, "client", 0)
		recoveredVal = recovered
	})
	c.OnError(func(context.Context, *Request, *Response, error) {
		hr.record(HookIDOnError, "client", 0)
	})
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusOK, "application/json", trc, int64(len(body))), nil
	})

	// Test-level guard, mirroring T-128: a decoder panic escaping to the
	// caller is the contract violation this test catches (hook spec §4.3.5).
	var resp *Response
	var err error
	var propagated any
	var target map[string]any
	func() {
		defer func() { propagated = recover() }()
		resp, err = c.R().SetResult(&target).Get("/t129")
	}()
	require.Nil(t, propagated,
		"T-129: the engine MUST recover a decoder panic (hook spec §4.3.5); it propagated to the caller instead: %v", propagated)

	require.Error(t, err)
	var codecErr *CodecError
	require.True(t, errors.As(err, &codecErr))
	require.Equal(t, "decode", codecErr.Op)
	require.True(t, codecErr.Panicked, "a recovered codec panic is flagged Panicked:true (11-api §7.3)")
	require.Contains(t, err.Error(), "t129-decoder-boom")
	require.Equal(t, "t129-decoder-boom", recoveredVal, "HK-006 receives the raw recover() value")

	// Event order (§4.3.5 "先触发 HK-006，再转为 *CodecError"; §5.1.2 step
	// 14b: decode panic → HK-011(result=nil, err) → HK-003): HK-002 already
	// ran before the decode stage (§4.3.3 HK-009 row "HK-002 已执行").
	require.Equal(t, []string{
		"HK-002/client/0",
		"HK-006/client/0",
		"HK-011/client/0",
		"HK-003/client/0",
	}, hr.order())

	require.Nil(t, afterDecodeResult, "HK-011 receives a nil result on decode failure (§5.1.2 step 14b)")
	var hk011Err *CodecError
	require.True(t, errors.As(afterDecodeErr, &hk011Err), "HK-011 receives the *CodecError")
	require.True(t, hk011Err.Panicked)

	// Body buffered, connection released (§4.3.3 HK-009 row): the
	// single-point cleanup closed the body exactly once.
	require.True(t, trc.closed.Load(), "the body MUST be closed on the panic path (12-perf §3.1)")
	require.Equal(t, int32(1), trc.closeCount.Load(), "single-point close: exactly once")

	require.NotNil(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode(), "the Response stays authoritative for the status")
	require.Nil(t, resp.Result(), "on decode failure the engine resets the slot (response.go contract)")
}

// TestCodec_ConcurrentReadSafety is T-130 (14-testing §3.2.3; 10-arch §4.5):
// 500 goroutines sharing one Client drive the encode and decode registries
// concurrently — the registries are runtime read-only, so `go test -race`
// MUST report no race and every request MUST produce an isolated, correct
// result.
//
// The in-flight semaphore (≤64) is Windows environment hardening against
// listener-backlog flakes, following the T-85 fix pattern in
// client_transport_test.go: 500 simultaneous dials overflow the httptest
// listener backlog (~200 on Windows), which surfaced as "connectex: No
// connection could be made..." in non-race runs — an environment flake, not
// a library defect. All 500 goroutines still run concurrently against the
// one shared Client; only the dial rate is capped. Every assertion below is
// unchanged.
func TestCodec_ConcurrentReadSafety(t *testing.T) {
	srv := newTestServer(t, echoHandler(t))
	c := newTestClient(t, srv)
	errcReleaseIdleConns(t)

	const goroutines = 500
	const maxInFlight = 64
	sem := make(chan struct{}, maxInFlight)
	var wg sync.WaitGroup
	errs := make([]error, goroutines) // one slot per goroutine: no shared writes
	wg.Add(goroutines)
	for i := range goroutines {
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			var out map[string]any
			resp, err := c.R().
				SetBody(map[string]int{"g": i}). // encode path (registry read)
				SetResult(&out).                 // decode path (registry read)
				Execute(http.MethodPost, "/concurrent-codec")
			if err != nil {
				errs[i] = err
				return
			}
			if !resp.IsSuccess() {
				errs[i] = fmt.Errorf("goroutine %d: status %d", i, resp.StatusCode())
				return
			}
			// Isolation: each goroutine's echo MUST carry exactly its own
			// payload — no cross-request bleed-through (registry read-only).
			// The built-in JSON encoder is a json.Encoder, whose Encode
			// appends a newline to the wire bytes; the echo returns them
			// verbatim, so compare with the suffix trimmed.
			if gotBody := strings.TrimSpace(fmt.Sprint(out["body"])); gotBody != fmt.Sprintf(`{"g":%d}`, i) {
				errs[i] = fmt.Errorf("goroutine %d: echo body = %q, want %q", i, gotBody, fmt.Sprintf(`{"g":%d}`, i))
			}
		}()
	}
	wg.Wait()

	for i, err := range errs {
		require.NoError(t, err, "goroutine %d MUST succeed", i)
	}
	// The race detector is the concurrency assertion itself (T-130): this
	// test running green under -race proves the runtime read-only registry
	// is race-free (10-arch §4.5).
}

// TestDecoder_UnknownContentType_CodecError is T-74 (hook spec §9.1.2
// category 3, §4.3.5, §6.3.5): a response Content-Type that misses both the
// registry and the built-in fallback returns *CodecError{Op:"decode",
// NotFound:true}; HK-003 MUST fire; the body MUST stay buffered and the
// connection released — proven by the follow-up request reusing the same
// keep-alive connection.
func TestDecoder_UnknownContentType_CodecError(t *testing.T) {
	var mu sync.Mutex
	var remotes []string
	var calls atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		remotes = append(remotes, r.RemoteAddr)
		mu.Unlock()
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/x-unknown")
			_, _ = w.Write([]byte("raw-unknown-payload"))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})

	c := newTestClient(t, srv)
	errcReleaseIdleConns(t)
	onErrCalls := 0
	var onErrResp *Response
	c.OnError(func(_ context.Context, _ *Request, resp *Response, _ error) {
		onErrCalls++
		onErrResp = resp
	})

	var target map[string]any
	resp, err := c.R().SetResult(&target).Get("/unknown")
	require.Error(t, err)

	var codecErr *CodecError
	require.True(t, errors.As(err, &codecErr), "a decode lookup miss surfaces as *CodecError (§4.3.5)")
	require.Equal(t, "decode", codecErr.Op)
	require.Equal(t, "application/x-unknown", codecErr.ContentType, "ContentType carries the normalized lookup key")
	require.True(t, codecErr.NotFound, "registry AND built-in fallback missed (T-74)")
	require.False(t, codecErr.Panicked)
	require.ErrorIs(t, err, ErrDecoderNotFound, "a decode miss carries the specific ErrDecoderNotFound sentinel")
	require.ErrorIs(t, err, ErrCodecNotFound, "the specific sentinel also matches the ErrCodecNotFound umbrella")

	require.Equal(t, 1, onErrCalls, "HK-003 MUST fire (§4.3.3 HK-009 row)")
	require.NotNil(t, onErrResp, "HK-003 observes the response that was received")

	// The body is buffered and NOT lost: the call site can still handle it
	// manually (T-74), while the failed decode slot reads nil.
	require.NotNil(t, resp)
	require.Equal(t, "raw-unknown-payload", resp.String())
	kept, readErr := io.ReadAll(resp.Body())
	require.NoError(t, readErr)
	require.Equal(t, []byte("raw-unknown-payload"), kept, "resp.Body() stays readable for manual handling")
	require.Nil(t, resp.Result(), "on decode failure the engine resets the slot (response.go contract)")

	// Connection released (T-74): the follow-up request reuses the same
	// keep-alive connection, so the failed decode leaked nothing.
	resp2, err2 := c.R().Get("/plain")
	require.NoError(t, err2)
	require.True(t, resp2.IsSuccess())

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, remotes, 2)
	require.Equal(t, remotes[0], remotes[1],
		"the connection was released and stayed reusable (body buffered + drained/closed)")
}

// TestDecoder_PartialResultWithError_NoSilentLoss is T-75 (hook spec §9.1.2
// category 3, §4.3.5, §4.2.3): a decoder that populated part of the target
// and then failed MUST short-circuit as *CodecError — the error wins over
// the partial data (Result() reads nil), and the original body MUST stay
// readable from resp.Body() for troubleshooting.
func TestDecoder_PartialResultWithError_NoSilentLoss(t *testing.T) {
	errPartial := errors.New("t75-partial-failure")
	type partialTarget struct {
		A string `json:"a"`
		B string `json:"b"`
	}
	body := []byte(`{"a":"alpha","b":"beta"}`)

	c := New()
	c.SetDecoder("application/json", DecoderFunc(func(_ io.Reader, v any) error {
		if p, ok := v.(*partialTarget); ok {
			p.A = "alpha" // the decoder wrote a partial field...
		}
		return errPartial // ...and then failed
	}))
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusOK, "application/json",
			io.NopCloser(bytes.NewReader(body)), int64(len(body))), nil
	})

	var target partialTarget
	resp, err := c.R().SetResult(&target).Get("/partial")
	require.Error(t, err, "the error takes priority over the partial data (T-75)")

	var codecErr *CodecError
	require.True(t, errors.As(err, &codecErr), "the engine MUST short-circuit with *CodecError (§4.3.5)")
	require.Equal(t, "decode", codecErr.Op)
	require.False(t, codecErr.NotFound)
	require.False(t, codecErr.Panicked)
	require.ErrorIs(t, err, errPartial, "the raw codec error stays in the errors.Is chain (11-api §7.4 rule 1)")

	require.NotNil(t, resp)
	require.Nil(t, resp.Result(), "the partial result MUST NOT be silently returned — the slot is reset")
	kept, readErr := io.ReadAll(resp.Body())
	require.NoError(t, readErr)
	require.Equal(t, body, kept, "the original Body MUST still be readable from resp.Body() (T-75)")
}

// TestRequestBody_EdgeSizes_NilEmptyOversize is T-76 (hook spec §9.1.2
// category 3, §5.3, §7.1, §4.3.2): a nil or empty body skips encoding
// entirely (HK-008 is not invoked) and goes on the wire with ContentLength 0;
// a body beyond SetRequestBodyLimit short-circuits with an error and is never
// dispatched. The spec's ">100MB" example is exercised through a
// proportionally small limit — the short-circuit contract is size-invariant
// and a unit test MUST NOT allocate 100MB to prove it.
func TestRequestBody_EdgeSizes_NilEmptyOversize(t *testing.T) {
	// wireFacts captures what the synthetic transport observed on the wire.
	type wireFacts struct {
		contentLength int64
		body          string
	}
	// newEnv builds a client whose JSON encoder counts invocations and whose
	// synthetic transport captures the wire facts of the built request.
	newEnv := func(t *testing.T) (*Client, *atomic.Int32, *wireFacts) {
		t.Helper()
		var encoderCalls atomic.Int32
		got := &wireFacts{}
		c := New()
		c.SetEncoder("application/json", EncoderFunc(func(w io.Writer, _ any) error {
			encoderCalls.Add(1)
			_, err := w.Write([]byte(`{"encoded":true}`))
			return err
		}))
		c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
		c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			got.contentLength = req.ContentLength
			if req.Body != nil {
				b, _ := io.ReadAll(req.Body)
				got.body = string(b)
			}
			return midStubResponse(req, http.StatusOK, "", io.NopCloser(strings.NewReader("")), 0), nil
		})
		return c, &encoderCalls, got
	}

	t.Run("nil body skips encoding", func(t *testing.T) {
		c, encoderCalls, got := newEnv(t)
		resp, err := c.R().Get("/nil-body")
		require.NoError(t, err)
		require.True(t, resp.IsSuccess())
		require.Equal(t, int32(0), encoderCalls.Load(),
			"Body=nil → the engine MUST skip encoding; HK-008 is not invoked (§4.3.2)")
		require.Equal(t, int64(0), got.contentLength, "ContentLength MUST be 0 (T-76)")
		require.Empty(t, got.body)
	})

	t.Run("empty body skips encoding", func(t *testing.T) {
		c, encoderCalls, got := newEnv(t)
		resp, err := c.R().SetBody("").Execute(http.MethodPost, "/empty-body")
		require.NoError(t, err)
		require.True(t, resp.IsSuccess())
		require.Equal(t, int32(0), encoderCalls.Load(),
			"an empty raw body is passed through verbatim — no Codec lookup (11-api §3.2, T-105)")
		require.Equal(t, int64(0), got.contentLength, "ContentLength MUST be 0 (T-76)")
		require.Empty(t, got.body)
	})

	t.Run("oversize body short-circuits", func(t *testing.T) {
		transportCalled := false
		c := New()
		c.SetRequestBodyLimit(10)
		c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
		c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			transportCalled = true
			return nil, errors.New("MUST NOT be reached")
		})

		resp, err := c.R().
			SetBody(strings.Repeat("a", 20)). // 20 bytes > limit 10
			Execute(http.MethodPost, "/oversize")
		require.Error(t, err, "a body beyond SetRequestBodyLimit MUST short-circuit with an error (T-76/T-100)")
		require.False(t, transportCalled, "the oversize request MUST NOT be dispatched")
		require.NotNil(t, resp, "engine-level failures still return a Response (C-01)")
		require.Equal(t, 0, resp.StatusCode())
	})

	t.Run("oversize encoded body short-circuits", func(t *testing.T) {
		transportCalled := false
		c := New()
		c.SetRequestBodyLimit(10)
		c.SetEncoder("application/json", EncoderFunc(func(w io.Writer, _ any) error {
			_, err := w.Write([]byte(`{"payload":"exceeds-the-limit"}`)) // 30 bytes > limit 10
			return err
		}))
		c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
		c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			transportCalled = true
			return nil, errors.New("MUST NOT be reached")
		})

		_, err := c.R().SetBody(map[string]any{"a": 1}).Execute(http.MethodPost, "/oversize-encoded")
		require.Error(t, err, "the encoded size re-enters the limit check (T-100)")
		require.False(t, transportCalled, "the oversize request MUST NOT be dispatched")
	})
}

// TestResponseBody_BrokenPipeMidRead is T-77 (hook spec §9.1.2 category 3,
// §5.4.2, §5.4.6; fault injection per 14-testing §4.2: the handler writes a
// partial body then aborts via panic(http.ErrAbortHandler)): the engine MUST
// return the read error and fire HK-003, the partially read payload MUST NOT
// be exposed as success, and the broken connection MUST NOT return to the
// pool — proven by the follow-up request requiring a fresh connection.
func TestResponseBody_BrokenPipeMidRead(t *testing.T) {
	var mu sync.Mutex
	newConns := 0
	var calls atomic.Int32

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			// Declare more than will ever arrive, send a prefix, then force
			// the connection down mid-body (14-testing §4.2 broken pipe).
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"parti`))
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			mu.Lock()
			newConns++
			mu.Unlock()
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	c := newTestClient(t, srv)
	errcReleaseIdleConns(t)
	onErrCalls := 0
	var onErrResp *Response
	c.OnError(func(_ context.Context, _ *Request, resp *Response, _ error) {
		onErrCalls++
		onErrResp = resp
	})

	resp, err := c.R().Get("/broken")
	require.Error(t, err, "a mid-read disconnect MUST surface as a read error (T-77)")
	require.NotNil(t, resp)
	require.Nil(t, resp.Bytes(), "the partially read payload MUST NOT be exposed as success")
	require.Equal(t, 1, onErrCalls, "HK-003 MUST fire (T-77)")
	require.NotNil(t, onErrResp, "the headers were received before the break: HK-003 observes the response")

	// The healthy follow-up MUST succeed — and require a brand-new
	// connection, proving the broken one was discarded, never pooled.
	resp2, err2 := c.R().Get("/healthy")
	require.NoError(t, err2)
	require.True(t, resp2.IsSuccess())

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 2, newConns,
		"the broken-pipe connection MUST NOT return to the pool: a fresh connection was required (T-77)")
}

// TestDecoder_InvalidUTF8_JSON is T-78 (hook spec §9.1.2 category 3,
// §4.3.5): a JSON body carrying invalid UTF-8 bytes MUST make the built-in
// JSON decoder return an error — wrapped as *CodecError — and MUST NOT
// panic; resp.Body() MUST preserve the original bytes.
func TestDecoder_InvalidUTF8_JSON(t *testing.T) {
	rawBody := []byte("\xff\xfe{\"a\":1}") // invalid UTF-8 prefix ahead of the JSON value

	c := New()            // built-in JSON decoder (CFG-004)
	c.baseTransport = nil // P2-11: drop the private New() clone so buildTransport honors the injected stub
	c.httpClient.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return midStubResponse(req, http.StatusOK, "application/json",
			io.NopCloser(bytes.NewReader(rawBody)), int64(len(rawBody))), nil
	})

	var target map[string]any
	resp, err := c.R().SetResult(&target).Get("/invalid-utf8")
	require.Error(t, err, "invalid UTF-8 MUST make the built-in JSON decoder fail (T-78)")

	var codecErr *CodecError
	require.True(t, errors.As(err, &codecErr), "the decode failure is wrapped as *CodecError (§4.3.5)")
	require.Equal(t, "decode", codecErr.Op)
	require.False(t, codecErr.NotFound, "the built-in decoder was found — decoding itself failed")
	require.False(t, codecErr.Panicked)

	require.NotNil(t, resp)
	require.Nil(t, resp.Result(), "on decode failure the engine resets the slot (response.go contract)")
	kept, readErr := io.ReadAll(resp.Body())
	require.NoError(t, readErr)
	require.Equal(t, rawBody, kept, "resp.Body() MUST preserve the original bytes (T-78)")
	// Reaching this point proves the decoder returned an error instead of
	// panicking (T-78 "MUST NOT panic").
}
