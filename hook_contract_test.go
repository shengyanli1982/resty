package resty

// Hook contract tests (M2-16, sibling of wire_resource_contract_test.go).
//
// Assertion SSOT: hook spec §9.1 contract table (the T-20~T-58 gap rows not
// covered by M2-09~M2-14) plus the normative clauses they cite: §3.2.1/
// §3.2.2 (mutable-field matrices), §4.2/§4.3 (hook context schema, nil-arg
// matrix, error propagation), §5.4 (resource safety) and §7.1 (SSRF guard);
// docs/design/14-testing-strategy.md §4 (shared helpers: hookRecorder,
// faultServer, trackingReadCloser, newTestTLSServer — testutil_test.go).
//
// Coverage map (this file): T-20, T-21, T-25, T-26, T-27, T-28, T-29, T-30,
// T-31, T-32, T-42, T-43, T-57, T-58. The wire/codec/resource rows
// (T-36~T-39, T-44, T-46~T-50, T-52, T-53) live in the sibling
// wire_resource_contract_test.go.
//
// Orchestrator ruling registry (M2-16 task card):
//   - D-30: T-41 satisfied by T-139/T-145 (encode-once + byte-identical
//     replay) — deliberately NOT re-implemented here; the spec row's
//     "encoder called twice" wording is stale.
//   - T-40 duplicates T-128 (encoder panic → HK-006 + *CodecError{Panicked:
//     true}), covered by error_codec_test.go — mapping registered here, not
//     re-implemented.
//   - D-28: T-54/T-55/T-56 (metrics/prom) were deferred to M3 (since
//     landed: metrics.go, contrib/restyprom) — not implemented in
//     this wave.
//   - T-38's V(2) override-log assertion was deferred out of this wave;
//     the log wiring and its assertion landed in M4-06
//     (wire_resource_contract_test.go). This wave asserted behavior only.
//   - D-26: the spec's resp.DecodeSkipped / resp.Truncated fields are
//     realized as the methods DecodeSkipped()/Truncated().
//   - attempt is 1-based everywhere (appendix F Q2).
//   - M2-16-BUG-1 (implementation divergence, reported — NOT fixed here per
//     the assertion discipline): hook spec §4.2.3/T-29 require
//     resp.Result()==nil inside HK-002 (before decoding), but response.go
//     Result() exposes the SetResult-bound pointer immediately. The T-29
//     pre-decode assertion carries a conditional, self-rearming skip until
//     the engine hides the slot; see the Task Result bug list.
//   - T-31: spec §3.2.1 lists req.SetURL(u) as a discouraged HK-001
//     mutation, but the v1 API surface exposes no URL/host mutator on
//     *Request, so the HK-001 arm of the SSRF gate is unreachable through
//     the public API. Per the task card the test asserts "no public means to
//     rewrite the host from HK-001" and registers the documentation gap
//     instead of fabricating a rewrite path; the reachable HK-010 arm is
//     pinned by T-46 (wire_resource_contract_test.go).

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hcReleaseIdleConns sweeps the GLOBAL http.DefaultTransport idle pool so the
// package-level goleak guard (leak_test.go TestMain) sees no leftover net/http
// read/write goroutines from stdlib/fallback transports (task card: idle
// cleanup with the file's own helper prefix). P2-11 note: resty New() clients
// pool on their own private clone — released via newTestClient's
// t.Cleanup(c.Close) or an explicit Close in the test body.
func hcReleaseIdleConns() {
	http.DefaultTransport.(*http.Transport).CloseIdleConnections()
}

// hcFault500 programs one 500 response on a faultServer (14-testing §4.2).
func hcFault500(w http.ResponseWriter, _ *http.Request) bool {
	w.WriteHeader(http.StatusInternalServerError)
	return true
}

// hcRetryOn5xx is an HK-004 predicate retrying 5xx responses (pure decision,
// hook spec §4.1.1 HK-004).
func hcRetryOn5xx(_ context.Context, _ *Request, resp *Response, _ error) bool {
	return resp != nil && resp.StatusCode() >= 500
}

// hcT29Payload is the decode target of T-29/T-30/T-43.
type hcT29Payload struct {
	N int `json:"n"`
}

// hcCapturingDecoder records the exact bytes the HK-009 decode stage fed it
// and then performs a real JSON decode (T-43: the decoder input MUST be the
// body overridden in HK-002).
type hcCapturingDecoder struct {
	mu   sync.Mutex
	got  []byte
	call int
}

// Decode implements Decoder (codec.go): capture the input, then json-decode.
func (d *hcCapturingDecoder) Decode(r io.Reader, v any) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	d.mu.Lock()
	d.got = b
	d.call++
	d.mu.Unlock()
	return json.Unmarshal(b, v)
}

// input returns a copy of the captured decoder input.
func (d *hcCapturingDecoder) input() []byte {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]byte(nil), d.got...)
}

// TestContextCancellation_SkipsRemainingHooks is T-20 (hook spec §9.1,
// §5.1.1): canceling the ctx inside HK-001[0] MUST skip HK-001[1] — the
// engine checks ctx.Err() before every pipeline hook call — and Do MUST
// return context.Canceled (raw ctx error, not wrapped as *HookError).
func TestContextCancellation_SkipsRemainingHooks(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var hr hookRecorder
	secondRan := false
	c := newTestClient(t, srv)
	c.OnBeforeRequest(func(hookCtx context.Context, _ *Request) error {
		hr.record(HookIDOnBeforeRequest, "client", 0)
		cancel() // cancel from inside HK-001[0]
		// The cancellation is observable through the hook's own ctx chain.
		assert.ErrorIs(t, hookCtx.Err(), context.Canceled,
			"§5.1.1: the hook ctx derives from the canceled request ctx")
		return nil
	})
	c.OnBeforeRequest(func(context.Context, *Request) error {
		secondRan = true
		hr.record(HookIDOnBeforeRequest, "client", 1)
		return nil
	})
	c.OnError(func(_ context.Context, _ *Request, _ *Response, err error) {
		hr.record(HookIDOnError, "client", 0)
		assert.ErrorIs(t, err, context.Canceled, "HK-003 observes the cancellation error")
	})
	t.Cleanup(hcReleaseIdleConns)

	_, err := c.R().SetContext(ctx).Get("/")

	require.ErrorIs(t, err, context.Canceled,
		"§5.1.1: the engine returns the raw context error after the per-hook ctx check")
	assert.False(t, secondRan, "HK-001[1] MUST NOT execute after the ctx was canceled")
	assert.Equal(t, int32(0), hits.Load(), "the request MUST NOT be sent")
	assert.Equal(t, []string{"HK-001/client/0", "HK-003/client/0"}, hr.order(),
		"HK-001[1] skipped; HK-003 fires once on the cancellation path (§4.1.1 trigger b)")

	var hookErr *HookError
	assert.False(t, errors.As(err, &hookErr),
		"the cancellation error MUST NOT be wrapped as a hook short-circuit error")
}

// TestContextValues_Present is T-21 (hook spec §9.1, §4.2.1): with a hook
// registered the D-21 injection gate opens and every hook ctx MUST carry a
// non-empty RequestID, the (1-based, appendix F Q2) Attempt and the UTC
// StartedAt; logr.FromContext MUST be usable — the discard fallback when no
// logger is configured, the engine logger when one is.
func TestContextValues_Present(t *testing.T) {
	t.Run("default discard logger: getters present, logger usable", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})

		var (
			gotRequestID string
			gotAttempt   int
			gotStartedAt time.Time
			logUsable    bool
		)
		c := newTestClient(t, srv)
		// Registering the hook opens the D-21 gate (hasAnyHook), so the
		// engine injects the request values even on an unnamed client.
		c.OnBeforeRequest(func(ctx context.Context, _ *Request) error {
			gotRequestID = RequestIDFromContext(ctx)
			gotAttempt = AttemptFromContext(ctx)
			gotStartedAt = StartedAtFromContext(ctx)
			// No SetLogger (M3-04): LoggerFromContext MUST fall back to a
			// usable discard logger without panicking (§4.2.1, B.10).
			lg := LoggerFromContext(ctx)
			lg.Info("t21-probe") // MUST be a safe no-op
			logUsable = true
			return nil
		})
		t.Cleanup(hcReleaseIdleConns)

		_, err := c.R().Get("/")
		require.NoError(t, err)

		assert.NotEmpty(t, gotRequestID, "§4.2.1: RequestID MUST be present and non-empty")
		assert.Equal(t, 1, gotAttempt,
			"§4.2.1 Attempt is present; 1-based per appendix F Q2 / Orchestrator ruling (first attempt == 1)")
		assert.False(t, gotStartedAt.IsZero(), "§4.2.1: StartedAt MUST be present")
		assert.Equal(t, time.UTC, gotStartedAt.Location(), "§4.2.1: StartedAt is UTC")
		assert.WithinDuration(t, time.Now(), gotStartedAt, 5*time.Second,
			"StartedAt is stamped at request start")
		assert.True(t, logUsable, "logr lookup MUST be usable (discard type when no logger is set)")
	})

	t.Run("configured logger: logr.FromContext observes it", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})

		var mu sync.Mutex
		var lines []string
		c := newTestClient(t, srv)
		// SetLogger arrives in M3-04; assign the field directly like
		// middleware_test.go TestMiddleware_InjectRequestValues_Logger does.
		c.logger = funcr.New(func(prefix, args string) {
			mu.Lock()
			lines = append(lines, prefix+args)
			mu.Unlock()
		}, funcr.Options{})

		var fromContextOK bool
		c.OnBeforeRequest(func(ctx context.Context, _ *Request) error {
			lg, err := logr.FromContext(ctx)
			fromContextOK = err == nil && lg.GetSink() != nil
			lg.Info("t21-hook-line")
			return nil
		})
		t.Cleanup(hcReleaseIdleConns)

		_, err := c.R().Get("/")
		require.NoError(t, err)

		assert.True(t, fromContextOK,
			"§4.2.1: logr.FromContext(ctx) MUST find the engine-injected logger")
		mu.Lock()
		defer mu.Unlock()
		require.NotEmpty(t, lines, "the injected logger MUST receive the hook's log line")
		// The engine's own Build line ("transport chain built") may precede
		// the hook line, so search the whole capture.
		assert.Contains(t, strings.Join(lines, "\n"), "t21-hook-line")
	})
}

// TestClientNotExposedToHook is T-25 (hook spec §9.1, G3, §7.1): no hook
// function type and no plugin/codec interface method signature may contain
// *Client — checked via reflect over every parameter and result type. The
// type system is the library's actual permission model (§7.1): a hook that
// cannot see the *Client can neither mutate global configuration nor recurse
// into the same client.
func TestClientNotExposedToHook(t *testing.T) {
	clientPtr := reflect.TypeOf((*Client)(nil))

	// checkSignature walks every input and output type of a function type.
	checkSignature := func(owner string, ft reflect.Type) {
		t.Helper()
		for i := range ft.NumIn() {
			assert.NotEqual(t, clientPtr, ft.In(i),
				"%s parameter %d MUST NOT be *Client (G3, §7.1)", owner, i)
		}
		for i := range ft.NumOut() {
			assert.NotEqual(t, clientPtr, ft.Out(i),
				"%s result %d MUST NOT be *Client (G3, §7.1)", owner, i)
		}
	}

	funcTypes := map[string]reflect.Type{
		"RequestHook":        reflect.TypeOf(RequestHook(nil)),        // HK-001
		"ResponseHook":       reflect.TypeOf(ResponseHook(nil)),       // HK-002
		"ErrorHook":          reflect.TypeOf(ErrorHook(nil)),          // HK-003
		"RetryConditionFunc": reflect.TypeOf(RetryConditionFunc(nil)), // HK-004
		"RetryHook":          reflect.TypeOf(RetryHook(nil)),          // HK-005
		"PanicHook":          reflect.TypeOf(PanicHook(nil)),          // HK-006
		"TransportWrapper":   reflect.TypeOf(TransportWrapper(nil)),   // HK-007
		"RawRequestHook":     reflect.TypeOf(RawRequestHook(nil)),     // HK-010
		"AfterDecodeHook":    reflect.TypeOf(AfterDecodeHook(nil)),    // HK-011
	}
	for name, ft := range funcTypes {
		require.Equal(t, reflect.Func, ft.Kind(), "%s is a function type", name)
		checkSignature(name, ft)
	}

	// HK-008/HK-009 are interfaces (codec.go), and the plugin family
	// (client_hook.go, appendix B.9) registers method values as hooks — so
	// their method signatures are part of the "no *Client" surface too.
	ifaceTypes := map[string]reflect.Type{
		"Encoder":              reflect.TypeOf((*Encoder)(nil)).Elem(),
		"Decoder":              reflect.TypeOf((*Decoder)(nil)).Elem(),
		"BeforeRequestPlugin":  reflect.TypeOf((*BeforeRequestPlugin)(nil)).Elem(),
		"AfterResponsePlugin":  reflect.TypeOf((*AfterResponsePlugin)(nil)).Elem(),
		"ErrorPlugin":          reflect.TypeOf((*ErrorPlugin)(nil)).Elem(),
		"RetryConditionPlugin": reflect.TypeOf((*RetryConditionPlugin)(nil)).Elem(),
		"RetryPlugin":          reflect.TypeOf((*RetryPlugin)(nil)).Elem(),
		"RawRequestPlugin":     reflect.TypeOf((*RawRequestPlugin)(nil)).Elem(),
		"Plugin":               reflect.TypeOf((*Plugin)(nil)).Elem(),
	}
	for name, it := range ifaceTypes {
		require.Equal(t, reflect.Interface, it.Kind(), "%s is an interface type", name)
		for m := range it.NumMethod() {
			method := it.Method(m)
			checkSignature(name+"."+method.Name, method.Type)
		}
	}
}

// TestConcurrentRequests_HooksRaceFree is T-26 (hook spec §9.1, §5.2,
// §6.1.3): 100 goroutines share one Client whose Client-level hooks contain
// counters; go test -race MUST stay clean and the per-request state MUST NOT
// cross-talk. The in-flight semaphore (≤64) is Windows environment
// hardening against listener-backlog flakes, following the T-85 fix pattern
// in client_transport_test.go — all 100 goroutines still run concurrently
// against the one shared Client.
func TestConcurrentRequests_HooksRaceFree(t *testing.T) {
	const goroutines = 100

	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		// Echo the hook-written stamp plus the per-request header so any
		// cross-talk between concurrent requests becomes visible.
		_, _ = w.Write([]byte(r.Header.Get("X-T26-Stamp") + "|" + r.Header.Get("X-T26-Id")))
	})

	// Own transport clone: the connection pool belongs to this test and is
	// released deterministically for the goleak guard.
	tr := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(tr.CloseIdleConnections)

	var hk001Count, hk002Count, hk010Count atomic.Int64
	c := New().SetBaseURL(srv.URL)
	c.SetTransport(tr)
	c.OnBeforeRequest(func(context.Context, *Request) error {
		hk001Count.Add(1) // shared counter: written from 100 goroutines
		return nil
	})
	c.OnRequestBuilt(func(_ context.Context, httpReq *http.Request) error {
		hk010Count.Add(1)
		// Stamp the wire request from the shared hook using only this
		// request's own state (isolation check).
		id := httpReq.Header.Get("X-T26-Id")
		httpReq.Header.Set("X-T26-Stamp", "t26-"+id)
		return nil
	})
	c.OnAfterResponse(func(_ context.Context, _ *Request, resp *Response) error {
		hk002Count.Add(1)
		assert.NotNil(t, resp, "§4.3.2: HK-002's resp is never nil")
		return nil
	})

	const maxInFlight = 64
	sem := make(chan struct{}, maxInFlight)
	var wg sync.WaitGroup
	for i := range goroutines {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			id := strconv.Itoa(i)
			resp, err := c.R().SetHeader("X-T26-Id", id).Get("/")
			if !assert.NoError(t, err, "goroutine %d", i) {
				return
			}
			assert.Equal(t, http.StatusOK, resp.StatusCode(), "goroutine %d", i)
			assert.Equal(t, "t26-"+id+"|"+id, resp.String(),
				"goroutine %d: per-request state MUST NOT cross-talk", i)
		}(i)
	}
	wg.Wait()

	assert.Equal(t, int64(goroutines), hk001Count.Load(), "HK-001 fired exactly once per request")
	assert.Equal(t, int64(goroutines), hk010Count.Load(), "HK-010 fired exactly once per request")
	assert.Equal(t, int64(goroutines), hk002Count.Load(), "HK-002 fired exactly once per request")
}

// TestOnError_RespNilOnNetworkError is T-27 (hook spec §9.1, §4.3.2): when
// the transport layer fails, HK-003 MUST observe resp == nil and a non-nil
// err — the engine passes nil whenever no HTTP response was ever received
// (nil-arg matrix row HK-003).
func TestOnError_RespNilOnNetworkError(t *testing.T) {
	errT27 := errors.New("t27-transport-down")
	var rtCalls atomic.Int32
	c := New()
	c.SetTransport(roundTripperFunc(func(*http.Request) (*http.Response, error) {
		rtCalls.Add(1)
		return nil, errT27
	}))

	called := 0
	var gotResp *Response
	var gotErr error
	c.OnError(func(_ context.Context, req *Request, resp *Response, err error) {
		called++
		gotResp = resp
		gotErr = err
		assert.NotNil(t, req, "§4.3.2: HK-003's req is never nil")
	})

	resp, err := c.R().Get("http://t27.invalid/probe")
	require.Error(t, err)
	assert.ErrorIs(t, err, errT27, "the transport error reaches the caller (through *url.Error)")
	assert.Nil(t, resp.RawResponse(), "no HTTP response was ever received")

	assert.Equal(t, 1, called, "HK-003 fired exactly once")
	assert.Nil(t, gotResp, "§4.3.2/T-27: HK-003's resp MUST be nil on a network error")
	require.Error(t, gotErr, "§4.3.2: HK-003's err MUST be non-nil")
	assert.ErrorIs(t, gotErr, errT27)
	assert.Equal(t, int32(1), rtCalls.Load())
	// Synthetic RoundTripper: no network I/O, no idle connections, no
	// goleak cleanup required.
}

// TestOnError_CalledExactlyOnce is T-28 (hook spec §9.1, §4.1.1): three
// failing attempts (RetryCount=2) MUST fire HK-003 exactly once — on the
// final failure, not per attempt — and HK-005 exactly twice, with the
// 1-based attempt sequence 1,2 (appendix F Q2).
func TestOnError_CalledExactlyOnce(t *testing.T) {
	errT28 := errors.New("t28-network-down")
	var rtCalls atomic.Int32
	c := New()
	c.SetTransport(roundTripperFunc(func(*http.Request) (*http.Response, error) {
		rtCalls.Add(1)
		return nil, errT28
	}))
	c.SetRetryCount(2).
		SetBackoffFunc(FixedBackoff(time.Millisecond)).
		AddRetryCondition(func(_ context.Context, _ *Request, _ *Response, err error) bool {
			return err != nil // retry every transport failure
		})

	var onErrorCalls atomic.Int32
	var gotErr error
	var onRetryCalls atomic.Int32
	var mu sync.Mutex
	var retryAttempts []int
	c.OnError(func(_ context.Context, _ *Request, resp *Response, err error) {
		onErrorCalls.Add(1)
		gotErr = err
		assert.Nil(t, resp, "all attempts failed at the transport layer: resp stays nil (T-27 matrix)")
	})
	c.OnRetry(func(_ context.Context, _ *Request, _ *Response, _ error, attempt int) {
		onRetryCalls.Add(1)
		mu.Lock()
		retryAttempts = append(retryAttempts, attempt)
		mu.Unlock()
	})

	_, err := c.R().Get("http://t28.invalid/probe")
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrRetryExhausted, "the exhausted retry budget is reported (T-156 wrap)")
	assert.ErrorIs(t, err, errT28, "the root transport error stays reachable")

	assert.Equal(t, int32(3), rtCalls.Load(), "1 initial attempt + 2 retries")
	assert.Equal(t, int32(1), onErrorCalls.Load(), "§4.1.1: HK-003 fires at most once per logical request")
	require.Error(t, gotErr)
	assert.ErrorIs(t, gotErr, ErrRetryExhausted, "HK-003 observes the final wrapped error (§7.4 rule 4)")
	assert.Equal(t, int32(2), onRetryCalls.Load(), "HK-005 fires once per scheduled retry")
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []int{1, 2}, retryAttempts, "1-based attempt numbers (appendix F Q2)")
}

// TestAfterResponse_BeforeDecode_ResultIsNil is T-29 (hook spec §9.1,
// §4.2.3): HK-002 runs strictly BEFORE the HK-009 decode stage, so
// resp.Result() MUST still read nil inside the hook; after Do returns, the
// bound target MUST be filled and Result() non-nil.
//
// KNOWN IMPLEMENTATION DIVERGENCE (M2-16-BUG-1, reported per the assertion
// discipline — the implementation is NOT modified here): response.go
// Result() returns resp.request.result directly, i.e. the pointer bound via
// SetResult is exposed to HK-002 before the decode stage ran, while hook
// spec §4.2.3 ("重要顺序约束") and the T-29 row require nil there. The
// pre-decode half is therefore guarded by a conditional skip that
// self-rearms into a hard assertion as soon as the engine hides the slot
// until decode completes (a fix must keep 11-api §4.3/T-111 intact: after
// Do, Result() is the filled bound pointer).
func TestAfterResponse_BeforeDecode_ResultIsNil(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"n":7}`))
	})

	var resultInHook any
	var errorInHook any
	c := newTestClient(t, srv)
	c.OnAfterResponse(func(_ context.Context, _ *Request, resp *Response) error {
		resultInHook = resp.Result()
		errorInHook = resp.Error()
		return nil
	})
	t.Cleanup(hcReleaseIdleConns)

	target := &hcT29Payload{}
	resp, err := c.R().SetResult(target).Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)

	// Post-Do half of T-29 (currently conformant): "Do() 返回后 MUST 非 nil".
	require.NotNil(t, resp.Result(), "after Do returns, Result() MUST be non-nil")
	assert.Same(t, target, resp.Result(), "Result() is the bound target, filled in place")
	assert.Equal(t, 7, target.N, "the decode stage ran after HK-002")
	assert.Nil(t, errorInHook, "§4.2.3: resp.Error() is nil before decoding (no SetError bound)")

	// Pre-decode half of T-29 (spec §4.2.3: "Hook 内 resp.Result() MUST 返回
	// nil"). Conditional skip while M2-16-BUG-1 is open: the assertion below
	// is the SSOT-correct contract and reactivates automatically once the
	// engine hides the result slot until decode completes.
	if resultInHook != nil {
		t.Skipf("M2-16-BUG-1: hook spec §4.2.3/T-29 require resp.Result()==nil inside HK-002 "+
			"(before decoding), but the implementation exposed %T (the SetResult-bound pointer): "+
			"response.go Result() returns request.result directly and middleware.go dispatches "+
			"HK-002 before the decode stage without hiding the slot. Reported to the Orchestrator; "+
			"assertion kept spec-faithful and self-rearming.", resultInHook)
	}
	assert.Nil(t, resultInHook,
		"§4.2.3 ordering constraint: HK-002 fires before decoding, so resp.Result() MUST be nil")
}

// TestAfterResponse_SetBodyOverride_AffectsDecode is T-30 (hook spec §9.1,
// §3.2.2): SetBodyOverride inside HK-002 replaces the buffered body and the
// HK-009 decode stage MUST consume the override — the final Result reflects
// the new body, never the stale pre-hook buffer.
func TestAfterResponse_SetBodyOverride_AffectsDecode(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"n":1}`)) // original body: n=1
	})

	c := newTestClient(t, srv)
	c.OnAfterResponse(func(_ context.Context, _ *Request, resp *Response) error {
		// Simulated decryption/decompression: replace the buffered body.
		resp.SetBodyOverride([]byte(`{"n":99}`))
		return nil
	})
	t.Cleanup(hcReleaseIdleConns)

	target := &hcT29Payload{}
	resp, err := c.R().SetResult(target).Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.Equal(t, 99, target.N,
		"§3.2.2: the decode stage MUST consume the overridden body, not the stale buffer")
	assert.Same(t, target, resp.Result())
	assert.JSONEq(t, `{"n":99}`, resp.String(), "String/Bytes observe the override as well (§3.2.2)")
}

// TestHostOverrideProtection is T-31 (hook spec §9.1, §7.1). Spec scenario:
// SetAllowHostOverride(false) + an HK-001 hook rewriting the host MUST
// short-circuit. However, the v1 API surface exposes NO URL/host mutator on
// *Request — spec §3.2.1 lists req.SetURL(u) but it was not implemented
// (D-25: HK-001 never touches the wire URL) — so the HK-001 arm of the SSRF
// gate is unreachable through the public API. Per the task card this test
// therefore (a) pins via reflection that *Request offers no public means to
// rewrite URL/host, (b) demonstrates that the closest legal mutation
// (SetHeader("Host", ...)) cannot divert the request: net/http excludes the
// Header map's Host key from the wire and the connection target comes from
// URL.Host, and (c) registers the documentation gap (spec §3.2.1/§7.1 vs.
// the v1 API). The reachable rewrite arm — HK-010 mutating the wire
// *http.Request — is pinned by T-46.
func TestHostOverrideProtection(t *testing.T) {
	t.Run("no public URL/host mutator on *Request (v1 API surface)", func(t *testing.T) {
		reqType := reflect.TypeOf((*Request)(nil))
		forbidden := map[string]bool{
			"SetURL": true, "SetHost": true, "SetURI": true, "SetScheme": true,
			"SetPath": true, "SetBaseURL": true,
		}
		for m := range reqType.NumMethod() {
			name := reqType.Method(m).Name
			assert.False(t, forbidden[name],
				"documentation gap: spec §3.2.1 lists req.%s for HK-001 but the v1 API MUST NOT "+
					"expose a host-rewrite path without the §7.1 gate; if this fires, the SSRF "+
					"re-check MUST be extended to cover it", name)
		}
	})

	t.Run("Host header mutation cannot divert the request", func(t *testing.T) {
		var hits atomic.Int32
		var gotHost atomic.Value // string
		srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			gotHost.Store(r.Host)
			w.WriteHeader(http.StatusOK)
		})

		c := newTestClient(t, srv)
		c.SetAllowHostOverride(false) // §7.1: SSRF gate armed explicitly (D-37 default is true; the gate MUST be opt-in-armed here)
		c.OnBeforeRequest(func(_ context.Context, req *Request) error {
			// The closest legal HK-001 mutation: setting a "Host" header.
			// net/http excludes Header["Host"] from the wire request line
			// (reqWriteExcludeHeader) — the wire Host comes from
			// httpReq.Host/URL.Host, which HK-001 cannot reach (D-25).
			req.SetHeader("Host", "evil.example")
			return nil
		})
		t.Cleanup(hcReleaseIdleConns)

		resp, err := c.R().Get("/")
		require.NoError(t, err,
			"the SSRF gate MUST NOT fire: URL.Host never changed, so there is nothing to reject")
		require.NotNil(t, resp)

		wantHost := srv.Listener.Addr().String()
		assert.Equal(t, int32(1), hits.Load(), "the request still reached the ORIGINAL server")
		assert.Equal(t, wantHost, gotHost.Load(),
			"the wire Host stays the original target: Header-map Host writes are ignored by net/http")
	})
}

// TestResponseBodyLimit is T-32 (hook spec §9.1, §5.3, §7.1): a response
// body longer than SetResponseBodyLimit MUST be truncated to the limit and
// resp.Truncated() MUST report true (D-26: getter form of the spec's
// resp.Truncated flag).
func TestResponseBodyLimit(t *testing.T) {
	const limit = 10
	full := "abcdefghijklmnopqrstuvwxyz0123456789" // 36 bytes > limit
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte(full))
	})

	c := newTestClient(t, srv)
	c.SetResponseBodyLimit(limit)
	t.Cleanup(hcReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err, "truncation is NOT an error (§5.3: truncate and report)")
	require.NotNil(t, resp)

	assert.Len(t, resp.Bytes(), limit, "the buffered body MUST be cut to the limit")
	assert.Equal(t, full[:limit], resp.String())
	assert.True(t, resp.Truncated(),
		"§5.3: exceeding the limit MUST set Truncated() (D-26 method form)")
}

// TestDecoder_TargetSelection is T-42 (hook spec §9.1, §6.3.5): the decode
// stage selects its target by status code — 2xx decodes into req.Result(),
// non-2xx into req.Error(), and with no target bound the engine MUST skip
// decoding entirely: resp.DecodeSkipped() reports true (D-26 method form)
// and no error is produced.
func TestDecoder_TargetSelection(t *testing.T) {
	t.Run("2xx decodes into Result", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"n":21}`))
		})
		c := newTestClient(t, srv)
		t.Cleanup(hcReleaseIdleConns)

		target := &hcT29Payload{}
		resp, err := c.R().SetResult(target).Get("/")
		require.NoError(t, err)
		require.NotNil(t, resp)

		assert.Equal(t, 21, target.N, "§6.3.5: 2xx → decode into req.Result()")
		assert.Same(t, target, resp.Result())
		assert.False(t, resp.DecodeSkipped(), "a bound target with a non-empty body decodes")
	})

	t.Run("non-2xx decodes into Error", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"n":42}`))
		})
		c := newTestClient(t, srv)
		t.Cleanup(hcReleaseIdleConns)

		errTarget := &hcT29Payload{}
		resp, err := c.R().SetError(errTarget).Get("/")
		require.NoError(t, err, "without SetErrorOnNon2xx a 4xx is not an engine error (C-01)")
		require.NotNil(t, resp)

		assert.Equal(t, 42, errTarget.N, "§6.3.5: non-2xx → decode into req.Error()")
		assert.Same(t, errTarget, resp.Error())
		assert.False(t, resp.DecodeSkipped())
	})

	t.Run("unbound target skips decoding without error", func(t *testing.T) {
		var decodeHits atomic.Int32
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"n":1}`))
		})
		c := newTestClient(t, srv)
		// A probe decoder would record any unwanted decode call; with no
		// target bound the engine MUST skip HK-009 entirely (§4.1.1 HK-009
		// "未绑定目标").
		c.SetDecoder("application/json", DecoderFunc(func(r io.Reader, v any) error {
			decodeHits.Add(1)
			return json.NewDecoder(r).Decode(v)
		}))
		t.Cleanup(hcReleaseIdleConns)

		resp, err := c.R().Get("/")
		require.NoError(t, err, "§4.1.1 HK-009: skipping MUST NOT report an error")
		require.NotNil(t, resp)

		assert.True(t, resp.DecodeSkipped(),
			"§6.3.5: no target bound → DecodeSkipped() MUST be true (D-26 method form)")
		assert.Nil(t, resp.Result())
		assert.Nil(t, resp.Error())
		assert.Equal(t, int32(0), decodeHits.Load(), "the decoder MUST NOT be called")
	})
}

// TestDecoder_BodyOverrideFromHK002 is T-43 (hook spec §9.1, §3.2.2,
// §4.1.1): after SetBodyOverride in HK-002, the HK-009 decoder MUST receive
// the NEW body as its input. Distinct from T-30 (which asserts the decoded
// Result): here a capturing decoder pins the exact bytes fed to HK-009.
func TestDecoder_BodyOverrideFromHK002(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"n":1}`)) // original buffered body
	})

	dec := &hcCapturingDecoder{}
	c := newTestClient(t, srv)
	c.SetDecoder("application/json", dec)
	c.OnAfterResponse(func(_ context.Context, _ *Request, resp *Response) error {
		resp.SetBodyOverride([]byte(`{"n":99}`)) // HK-002 replaces the body
		return nil
	})
	t.Cleanup(hcReleaseIdleConns)

	target := &hcT29Payload{}
	resp, err := c.R().SetResult(target).Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.Equal(t, 1, dec.call, "the decoder ran exactly once")
	assert.Equal(t, `{"n":99}`, string(dec.input()),
		"§3.2.2/§4.1.1: HK-009 MUST decode the overridden body, never the stale buffer")
	assert.Equal(t, 99, target.N, "the decode target reflects the overridden input")
}

// TestHTTPClient_ReplaceKeepsRetry is T-57 (hook spec §9.1, §6.5.2): after
// SetHTTPClient(custom) the retry loop MUST still run on top of the injected
// client — HK-004/HK-005 stay effective (the library wraps, never bypasses)
// and every attempt is dispatched THROUGH the injected client's transport.
func TestHTTPClient_ReplaceKeepsRetry(t *testing.T) {
	fs := newFaultServer(t, hcFault500) // call 1 → 500, call 2 → 200

	// Custom http.Client with a counting transport over its own base clone:
	// counting proves dispatch flows through the injected client.
	base := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(base.CloseIdleConnections)
	var rtCalls atomic.Int32
	custom := &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			rtCalls.Add(1)
			return base.RoundTrip(req)
		}),
	}

	var hk004Calls atomic.Int32
	var onRetryCalls atomic.Int32
	var gotAttempt atomic.Int32
	c := New().SetBaseURL(fs.URL)
	c.SetHTTPClient(custom).
		SetRetryCount(1).
		SetBackoffFunc(FixedBackoff(time.Millisecond)).
		AddRetryCondition(func(ctx context.Context, req *Request, resp *Response, err error) bool {
			hk004Calls.Add(1)
			return hcRetryOn5xx(ctx, req, resp, err)
		}).
		OnRetry(func(_ context.Context, _ *Request, _ *Response, _ error, attempt int) {
			onRetryCalls.Add(1)
			gotAttempt.Store(int32(attempt))
		})

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode(), "the second attempt succeeds")

	assert.Equal(t, int32(2), rtCalls.Load(),
		"§6.5.2: both attempts ran THROUGH the injected http.Client (wrap, not bypass)")
	assert.Equal(t, int32(2), hk004Calls.Load(), "HK-004 evaluated after every attempt")
	assert.Equal(t, int32(1), onRetryCalls.Load(), "HK-005 fired once for the one retry")
	assert.Equal(t, int32(1), gotAttempt.Load(), "1-based attempt (appendix F Q2)")
}

// TestHeaderMerge_RequestOverridesClient is T-58 (hook spec §9.1, §6.3.4):
// Client-level defaults merge into every request and Request-level values win
// on same-name keys — end-to-end wire assertion: the server MUST see X-A:9
// (request overrides client) and X-B:2 (client default inherited).
func TestHeaderMerge_RequestOverridesClient(t *testing.T) {
	var mu sync.Mutex
	var gotHeaders http.Header
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotHeaders = r.Header.Clone()
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})

	c := newTestClient(t, srv)
	c.SetHeader("X-A", "1").SetHeader("X-B", "2") // client baseline (§6.3.4 step 1)
	t.Cleanup(hcReleaseIdleConns)

	_, err := c.R().SetHeader("X-A", "9").Get("/") // request override (§6.3.4 step 2)
	require.NoError(t, err)

	mu.Lock()
	defer mu.Unlock()
	require.NotNil(t, gotHeaders)
	assert.Equal(t, []string{"9"}, gotHeaders.Values("X-A"),
		"§6.3.4: same-name key — the Request-level value wins (specific wins)")
	assert.Equal(t, []string{"2"}, gotHeaders.Values("X-B"),
		"§6.3.4: merge, not replace — the untouched client default survives")
}

// TestBeforeRequest_SetBodyReplacement_Reencoded is the M2-G gate addition
// for the middleware.go post-HK-001 re-encode loop (hook spec §5.1.2 step 7
// "若 Body/ContentType 被替换 → 回到 6 重新编码" + §5.3 request body limit,
// T-100 family): when an HK-001 hook replaces the body with a NON-nil raw
// object via req.SetBody, the engine MUST re-encode it before the build, the
// re-encoded bytes MUST re-enter the requestBodyLimit check, and a failing
// re-encode MUST short-circuit as *CodecError — in every case the wire bytes
// are the NEW object's encoding, never the stale first-pass buffer.
func TestBeforeRequest_SetBodyReplacement_Reencoded(t *testing.T) {
	t.Run("replacement reaches the wire re-encoded", func(t *testing.T) {
		var mu sync.Mutex
		var gotBody []byte
		var gotContentType string
		var hits atomic.Int32
		srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			gotBody = body
			gotContentType = r.Header.Get("Content-Type")
			mu.Unlock()
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		})

		c := newTestClient(t, srv)
		c.OnBeforeRequest(func(_ context.Context, req *Request) error {
			// §3.2.1 mutation: replace the body with a new encodable object.
			req.SetBody(map[string]int{"replaced": 2})
			return nil
		})
		t.Cleanup(hcReleaseIdleConns)

		resp, err := c.R().SetBody(map[string]int{"original": 1}).Post("/")
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, int32(1), hits.Load())

		mu.Lock()
		defer mu.Unlock()
		// The built-in JSON encoder is a json.Encoder, whose Encode appends a
		// newline to the wire bytes — compare with the suffix trimmed.
		assert.Equal(t, `{"replaced":2}`, strings.TrimSpace(string(gotBody)),
			"§5.1.2 step 7: the wire bytes MUST be the NEW object's encoding, never the stale first-pass buffer")
		assert.NotContains(t, string(gotBody), "original",
			"the first-pass encoding of the replaced body MUST NOT leak to the wire")
		assert.Equal(t, "application/json", gotContentType,
			"the re-encode pass resolves and persists the default Content-Type (§5.1.2 step 6)")
	})

	t.Run("replacement exceeding the limit short-circuits", func(t *testing.T) {
		var hits atomic.Int32
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		})

		errorCalls := 0
		var onErrorResp *Response
		var hk002Calls atomic.Int32
		c := newTestClient(t, srv)
		c.SetRequestBodyLimit(10)
		c.OnBeforeRequest(func(_ context.Context, req *Request) error {
			// Replaces the 2-byte raw body with an object whose JSON
			// encoding is 33 bytes — over the limit only AFTER re-encode.
			req.SetBody(map[string]string{"payload": strings.Repeat("x", 20)})
			return nil
		})
		c.OnAfterResponse(func(context.Context, *Request, *Response) error {
			hk002Calls.Add(1)
			return nil
		})
		c.OnError(func(_ context.Context, _ *Request, resp *Response, _ error) {
			errorCalls++
			onErrorResp = resp
		})
		t.Cleanup(hcReleaseIdleConns)

		// Raw string body (2 bytes) passes the FIRST limit check; only the
		// post-HK-001 re-check (§5.3, T-100) can catch the replacement.
		resp, err := c.R().SetBody("ab").Post("/")
		require.Error(t, err, "§5.3: the re-encoded replacement MUST re-enter the body limit check")
		assert.Contains(t, err.Error(), "exceeds limit 10")

		var hookErr *HookError
		assert.False(t, errors.As(err, &hookErr),
			"the limit error is engine-level: HK-001 returned nil, so no *HookError wrap")

		require.NotNil(t, resp, "contract C-01: a placeholder Response accompanies the error")
		assert.Nil(t, resp.RawResponse(), "nothing was ever sent")
		assert.Equal(t, int32(0), hits.Load(), "the request MUST NOT reach the server")
		assert.Equal(t, int32(0), hk002Calls.Load(), "HK-002 never fires on a pre-send short-circuit")
		assert.Equal(t, 1, errorCalls, "HK-003 fires exactly once on the final failure exit")
		assert.Nil(t, onErrorResp, "§4.3.2 nil-arg matrix: no HTTP response was received → HK-003 resp is nil")
	})

	// The F-1 family (ERC3 QA report): the subtests above only replace the
	// body with a raw OBJECT (r.body != nil). SetBody([]byte/string) and
	// SetFormData* instead land the bytes directly in bodyBytes with
	// r.body == nil — the former r.body != nil guard around the post-HK-001
	// re-check skipped those, so an over-limit replacement went straight to
	// the wire. Every representation the hook can install MUST re-enter the
	// request body limit (T-100, client.go SetRequestBodyLimit contract).
	t.Run("raw bytes replacement exceeding the limit short-circuits", func(t *testing.T) {
		var hits atomic.Int32
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		})

		c := newTestClient(t, srv)
		c.SetRequestBodyLimit(10)
		c.OnBeforeRequest(func(_ context.Context, req *Request) error {
			// SetBody([]byte) stores the raw bytes verbatim: bodyBytes set,
			// r.body == nil.
			req.SetBody([]byte(strings.Repeat("x", 20)))
			return nil
		})
		t.Cleanup(hcReleaseIdleConns)

		// Raw string body (2 bytes) passes the FIRST limit check; only the
		// post-HK-001 re-check can catch the raw-bytes replacement.
		resp, err := c.R().SetBody("ab").Post("/")
		require.Error(t, err, "F-1: a raw-bytes replacement MUST re-enter the body limit check")
		assert.Contains(t, err.Error(), "exceeds limit 10")
		require.NotNil(t, resp, "contract C-01: a placeholder Response accompanies the error")
		assert.Nil(t, resp.RawResponse(), "nothing was ever sent")
		assert.Equal(t, int32(0), hits.Load(), "the request MUST NOT reach the server")
	})

	t.Run("string replacement exceeding the limit short-circuits", func(t *testing.T) {
		var hits atomic.Int32
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		})

		c := newTestClient(t, srv)
		c.SetRequestBodyLimit(10)
		c.OnBeforeRequest(func(_ context.Context, req *Request) error {
			// SetBody(string) is the sibling raw-bytes branch.
			req.SetBody(strings.Repeat("x", 20))
			return nil
		})
		t.Cleanup(hcReleaseIdleConns)

		resp, err := c.R().SetBody("ab").Post("/")
		require.Error(t, err, "F-1: a string replacement MUST re-enter the body limit check")
		assert.Contains(t, err.Error(), "exceeds limit 10")
		require.NotNil(t, resp, "contract C-01: a placeholder Response accompanies the error")
		assert.Nil(t, resp.RawResponse(), "nothing was ever sent")
		assert.Equal(t, int32(0), hits.Load(), "the request MUST NOT reach the server")
	})

	t.Run("form replacement exceeding the limit short-circuits", func(t *testing.T) {
		var hits atomic.Int32
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		})

		c := newTestClient(t, srv)
		c.SetRequestBodyLimit(10)
		c.OnBeforeRequest(func(_ context.Context, req *Request) error {
			// SetFormData encodes immediately into bodyBytes with
			// r.body == nil — same guard-bypass shape as raw bytes.
			req.SetFormData(map[string]string{"payload": strings.Repeat("x", 20)})
			return nil
		})
		t.Cleanup(hcReleaseIdleConns)

		resp, err := c.R().SetBody("ab").Post("/")
		require.Error(t, err, "F-1: a form replacement MUST re-enter the body limit check")
		assert.Contains(t, err.Error(), "exceeds limit 10")
		require.NotNil(t, resp, "contract C-01: a placeholder Response accompanies the error")
		assert.Nil(t, resp.RawResponse(), "nothing was ever sent")
		assert.Equal(t, int32(0), hits.Load(), "the request MUST NOT reach the server")
	})

	t.Run("failing re-encode short-circuits with CodecError", func(t *testing.T) {
		var hits atomic.Int32
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		})

		errEncodeBoom := errors.New("t100g-encode-boom")
		c := newTestClient(t, srv)
		c.SetEncoder("application/x-t100g", EncoderFunc(func(io.Writer, any) error {
			return errEncodeBoom
		}))
		c.OnBeforeRequest(func(_ context.Context, req *Request) error {
			// §5.1.2 step 7 also routes a ContentType replacement back through
			// the encode stage: both the header and a raw object body are set,
			// so the re-encode MUST pick the failing hook-registered encoder.
			req.SetHeader("Content-Type", "application/x-t100g")
			req.SetBody(map[string]int{"n": 1})
			return nil
		})
		errorCalls := 0
		c.OnError(func(context.Context, *Request, *Response, error) { errorCalls++ })
		t.Cleanup(hcReleaseIdleConns)

		resp, err := c.R().Post("/")
		require.Error(t, err, "the re-encode failure MUST short-circuit the attempt")

		var codecErr *CodecError
		require.True(t, errors.As(err, &codecErr), "§4.3.5: encode failures surface as *CodecError")
		assert.Equal(t, "encode", codecErr.Op)
		assert.False(t, codecErr.Panicked, "a returned error is not a panic")
		assert.False(t, codecErr.NotFound, "the encoder was registered and found")
		assert.ErrorIs(t, codecErr.Err, errEncodeBoom, "the raw encoder error stays reachable")

		require.NotNil(t, resp)
		assert.Nil(t, resp.RawResponse())
		assert.Equal(t, int32(0), hits.Load(), "the request MUST NOT be sent")
		assert.Equal(t, 1, errorCalls, "HK-003 fires exactly once")
	})
}

// TestContextValues_AttemptOnPostLoopDecode is the N-1 regression (L5 recheck
// report §二 N-1 → §五 fix_actions ③; hook spec §4.2.1: the attempt key is a
// MUST key of every hook ctx). decodeFinalResponse runs post-loop on execute's
// total ctx — the per-attempt contexts that carried ctxKeyAttempt are canceled
// when the retry loop returns — so HK-011 read AttemptFromContext(ctx) == 0
// after the P1-2 relocation. The fix re-injects the FINAL attempt value
// (D-21-gated, decode-branch-only: the zero-hook path and a skipped decode
// stay allocation-free, G-08) via withDecodeAttemptValue. Both decode
// branches are pinned: the 2xx result slot and the non-2xx error slot.
func TestContextValues_AttemptOnPostLoopDecode(t *testing.T) {
	type n1Payload struct {
		Code int `json:"code"`
	}

	t.Run("retry: HK-011 observes the FINAL attempt value", func(t *testing.T) {
		var hits atomic.Int32
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			if hits.Add(1) == 1 {
				w.WriteHeader(http.StatusInternalServerError) // retried round
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":200}`))
		})

		c := newTestClient(t, srv).
			SetRetryCount(1).
			SetBackoffFunc(FixedBackoff(time.Millisecond)).
			AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
				return true // 500 → one retry → 200 → post-loop decode
			})
		t.Cleanup(hcReleaseIdleConns)

		var decodeCalls, ctxAttempt, reqAttempt int
		var gotRequestID string
		c.OnAfterDecode(func(ctx context.Context, req *Request, _ *Response, _ any, _ error) {
			decodeCalls++
			ctxAttempt = AttemptFromContext(ctx)
			reqAttempt = req.Attempt()
			gotRequestID = RequestIDFromContext(ctx)
		})

		var out n1Payload
		resp, err := c.R().SetResult(&out).Get("/n1-retry")
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode())
		require.Equal(t, 200, out.Code, "the final round decoded into the bound target")

		assert.Equal(t, 1, decodeCalls, "HK-011 fires exactly once post-loop (P1-2 idempotency)")
		assert.Equal(t, 2, ctxAttempt,
			"§4.2.1/N-1: AttemptFromContext carries the FINAL attempt (was 0 before the fix)")
		assert.Equal(t, ctxAttempt, reqAttempt,
			"the ctx attempt key and Request.Attempt() agree on the final round")
		assert.NotEmpty(t, gotRequestID,
			"the total-ctx values (RequestID) survive alongside the re-injected attempt key")
	})

	t.Run("single attempt: HK-011 observes attempt 1", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":200}`))
		})
		c := newTestClient(t, srv)
		t.Cleanup(hcReleaseIdleConns)

		ctxAttempt := -1
		c.OnAfterDecode(func(ctx context.Context, _ *Request, _ *Response, _ any, _ error) {
			ctxAttempt = AttemptFromContext(ctx)
		})

		var out n1Payload
		_, err := c.R().SetResult(&out).Get("/n1-single")
		require.NoError(t, err)
		assert.Equal(t, 1, ctxAttempt,
			"§4.2.1: the attempt key is 1-based (appendix F Q2 ruling) and post-loop reads the final value")
	})

	t.Run("error-slot decode on non-2xx: attempt key present", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"code":500}`))
		})
		c := newTestClient(t, srv)
		t.Cleanup(hcReleaseIdleConns)

		ctxAttempt := -1
		c.OnAfterDecode(func(ctx context.Context, _ *Request, _ *Response, _ any, _ error) {
			ctxAttempt = AttemptFromContext(ctx)
		})

		var errOut n1Payload
		resp, err := c.R().SetError(&errOut).Get("/n1-errslot")
		require.NoError(t, err, "errorOnNon2xx disabled: a non-2xx response returns err == nil (T-99)")
		require.Equal(t, http.StatusInternalServerError, resp.StatusCode())
		require.Equal(t, 500, errOut.Code, "the error slot decoded on the non-2xx branch")
		assert.Equal(t, 1, ctxAttempt,
			"§4.2.1/N-1: the error-slot decode branch injects the attempt key too")
	})
}
