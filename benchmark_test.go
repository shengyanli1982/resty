package resty

// Performance benchmarks (14-testing §5.1/§5.2, 12-perf §4/§5). M2-15 adds
// the hook/retry/dispatch set (B3/B4/B6~B9) plus the D-23 overhead gate and
// the parallel tracking benchmark on top of the M1 core set:
//
//	B1  BenchmarkNoHooks_Get            bare GET, no Hook, no SetResult   allocs ≤ 8  (redline > 12)
//	B2  BenchmarkNoHooks_PostJSON       POST + JSON body encode, no Hook  allocs ≤ 15 (redline > 20)
//	B3  BenchmarkWithHooks_Get          GET + 1×HK-001 + 1×HK-002         D-23: delta vs stdlib ≤ 10 (FAIL > 14)
//	B4  BenchmarkWithRetry_3Attempts    GET 500,500,200 → 3 attempts      D-23: ≤ 3×baseline+12 (FAIL > 3×baseline+24)
//	B5  BenchmarkWithCodec_JSON_Decode  POST + SetResult + JSON decode    allocs ≤ 16 (redline > 22)
//	B6  BenchmarkZeroHookDispatch       8 dispatch entries, zero Hook     allocs == 0 (hard assert)
//	B7  BenchmarkFiveHooks_Get          GET + 5 named no-op hooks         allocs − B1 == 0 (dispatch adds none)
//	B8  BenchmarkTransportWrapper       GET + 1 passthrough HK-007        tracking only (no redline)
//	B9  BenchmarkCodec_Registry_Lookup  lookupDecoder table hit           target 0 (ACHIEVED, O1 fast-path); assert ≤ 1
//	B10 BenchmarkRequestBuilder_Chain   10 chained setters                tracking only (no redline)
//	B11 BenchmarkStreaming_Get          streaming GET (SetDoNotParseResponse) + full body consumption; tracking only (no redline)
//	    BenchmarkStdlibBaseline_Get     bare net/http control on the same server
//	    BenchmarkNoHooks_Overhead       D-23 hard assert: resty − stdlib allocs delta ≤ 6 (CI-decidable)
//	    BenchmarkParallel_Get           b.RunParallel zero-Hook GET       tracking only (no redline)
//
// D-23 verdicts replace the absolute M1 redlines for the M2 rows: they are
// computed from the allocs/op of a SAME-ROUND run (every benchmark talks to
// the identical out-of-process server, D-22), so cross-benchmark deltas stay
// same-caliber. Only BenchmarkNoHooks_Overhead (delta ≤ 6), B6 (== 0) and B9
// (≤ 1 with the mime.ParseMediaType exemption) carry in-code hard asserts;
// the B3/B4/B7 verdicts are read from the same-round output table.
//
// Server topology (D-22): every network benchmark talks to an httptest
// server running in a SEPARATE PROCESS (re-exec of this test binary with
// RESTY_BENCH_SERVER=1). testing.B counts process-wide allocations, so an
// in-process httptest server silently charged ~30+ server-side allocs to
// every op; process isolation restores the client-only measurement the
// 12-perf redlines assume. The full http.Transport path over loopback TCP is
// preserved (14-testing §5.2 rule 3, no mock transports). All benchmarks
// (resty and stdlib baseline) use the identical out-of-process server
// setup, so cross-benchmark deltas stay same-caliber. Unit tests keep the
// in-process httptest helpers (testutil_test.go) unchanged.
//
// BenchmarkStdlibBaseline_Get is the M2 control baseline for
// BenchmarkNoHooks_Overhead (12-perf §5.1 as revised by D-23: allocs delta
// MUST stay ≤ 6, hard-asserted in-code). D-21: resty's zero-config path
// performs no context injection, so the bare http.Client comparison is
// apples-to-apples.
//
// Measurement rules (14-testing §5.2): 10 warm-up iterations before
// b.ResetTimer(); b.ReportAllocs() always; -benchtime/-count are supplied
// externally (SHOULD -benchtime=2s -count=10 for official runs). Benchmarks
// MUST NOT run under -race (14-testing §2.5: race runs cover tests only).

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// benchServerEnv marks the re-exec'd child process that hosts the
// out-of-process benchmark server (D-22).
const benchServerEnv = "RESTY_BENCH_SERVER"

// benchServerTestName is the test that runs the server inside the child
// process. It is selected via -test.run in the child and skipped everywhere
// else, so full-suite runs (go test ./...) are unaffected.
const benchServerTestName = "TestBenchServerProcess"

// benchPayload is the small JSON document used by the POST/decode
// benchmarks; it fits in one cache line pair so encoding cost stays
// representative of typical request bodies.
type benchPayload struct {
	Name  string `json:"name"`
	Value int    `json:"value"`
}

// benchJSONHandler drains any request body and replies 200 with a fixed
// application/json document, so encode- and decode-side benchmarks measure
// the client path, not server work. It is the mux fallback of the child
// benchmark server (all paths except /flaky).
func benchJSONHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"name":"bench","value":42}`))
	}
}

// benchFlakyHandler serves the B4 retry benchmark (M2-15): every cycle of
// three consecutive hits answers 500, 500, 200, driven solely by a
// process-wide hit counter (hit n → 500 when n%3 != 0). The benchmark issues
// its logical requests strictly sequentially and each one consumes exactly
// three hits (retryCount=2 + retry-on-5xx), so the counter stays phase-locked
// across iterations; the 10 warm-up rounds are full cycles too. The state
// lives in the server CHILD process (D-22), so it adds zero allocations to
// the measured parent and starts fresh for every -count run.
func benchFlakyHandler(hits *atomic.Int64) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
		if hits.Add(1)%3 != 0 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"name":"bench","value":42}`))
	}
}

// TestBenchServerProcess hosts the benchmark HTTP server inside a re-exec'd
// child test binary (D-22). The child serves benchJSONHandler on every path
// plus the stateful /flaky endpoint for B4 (benchFlakyHandler). Protocol:
//
//   - readiness: the listener URL is printed as the first stdout line;
//   - lifetime: the child blocks copying stdin until EOF, which happens when
//     the parent closes the stdin pipe during cleanup OR when the parent
//     process dies (pipe teardown by the OS) — so the server can never be
//     orphaned on any platform, including Windows;
//   - teardown: srv.Close() closes the listener and all tracked keep-alive
//     connections, letting the child's goleak-guarded TestMain exit cleanly.
//
// Outside the child (RESTY_BENCH_SERVER unset) the test skips, keeping
// `go test ./...` and -race runs green.
func TestBenchServerProcess(t *testing.T) {
	if os.Getenv(benchServerEnv) != "1" {
		t.Skip("internal: runs only inside the re-exec'd benchmark server process (D-22)")
	}

	var flakyHits atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("/flaky", benchFlakyHandler(&flakyHits))
	mux.Handle("/", benchJSONHandler())
	srv := httptest.NewServer(mux)
	// Unbuffered write; the parent reads exactly this first line.
	_, _ = io.WriteString(os.Stdout, srv.URL+"\n")

	// Block until stdin closes: normal parent cleanup or parent death.
	_, _ = io.Copy(io.Discard, os.Stdin)
	srv.Close()
}

// benchStartServerProcess re-execs this test binary as a child process that
// serves benchJSONHandler on a loopback httptest server, and returns the
// server base URL. The child is terminated via b.Cleanup (stdin close +
// Kill + Wait), so no server process outlives a benchmark.
//
// Cleanup order is LIFO: callers register the releaseDefaultIdleConns-based
// cleanup AFTER this helper so the client-side idle keep-alive connections —
// pooled on the benchmark client's OWN private transport clone (P2-11) and,
// for stdlib baselines, on http.DefaultTransport — are dropped BEFORE the
// child is killed, keeping the package-wide goleak guard (leak_test.go)
// green under -bench.
//
// Windows notes: exec.Command(os.Executable()) resolves the real binary path
// regardless of CWD; Process.Kill maps to TerminateProcess; the stdin-EOF
// path above is the primary graceful shutdown and Kill is the backstop.
func benchStartServerProcess(b *testing.B) string {
	b.Helper()

	exe, err := os.Executable()
	if err != nil {
		b.Fatalf("locate test binary: %v", err)
	}

	cmd := exec.Command(exe, "-test.run", "^"+benchServerTestName+"$")
	cmd.Env = append(os.Environ(), benchServerEnv+"=1")
	cmd.Stderr = os.Stderr // child diagnostics surface in the parent run

	stdin, err := cmd.StdinPipe()
	if err != nil {
		b.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		b.Fatalf("stdout pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		b.Fatalf("start server process: %v", err)
	}

	// Readiness handshake: first stdout line is the listener URL. If the
	// child dies first, the pipe closes and Scan returns an error.
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		b.Fatalf("server process produced no address: %v", err)
	}
	url := strings.TrimSpace(line)
	if !strings.HasPrefix(url, "http://") {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		b.Fatalf("server process printed unexpected address %q", url)
	}

	b.Cleanup(func() {
		// Graceful: EOF on stdin makes the child srv.Close() and exit 0.
		_ = stdin.Close()
		// Backstop: force-kill in case the child is wedged. Errors are
		// ignored on both calls — the process may already be gone.
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return url
}

// benchWarmupGet runs the 10 warm-up iterations mandated by 14-testing §5.2
// rule 2 (prime the connection pool) before b.ResetTimer().
func benchWarmupGet(b *testing.B, fn func() error) {
	b.Helper()
	for i := 0; i < 10; i++ {
		if err := fn(); err != nil {
			b.Fatalf("warm-up iteration %d: %v", i, err)
		}
	}
}

// BenchmarkNoHooks_Get is B1: bare GET with a zero-Hook client and no
// SetResult. Target allocs/op ≤ 8, CI redline > 12 (14-testing §5.1).
func BenchmarkNoHooks_Get(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	client := New().SetBaseURL(srvURL)
	// P2-11: the client pools connections on its OWN transport clone; closing
	// it releases that pool BEFORE the server child is killed (LIFO), keeping
	// the package-wide goleak guard green under -bench.
	b.Cleanup(func() { releaseDefaultIdleConns(client) })

	benchWarmupGet(b, func() error {
		_, err := client.R().Get("/ping")
		return err
	})

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := client.R().Get("/ping"); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

// BenchmarkNoHooks_PostJSON is B2: POST with JSON body encoding through the
// built-in jsonEncoder, zero Hooks, no SetResult. Target allocs/op ≤ 15,
// CI redline > 20 (14-testing §5.1).
func BenchmarkNoHooks_PostJSON(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	client := New().SetBaseURL(srvURL)
	// P2-11: the client pools connections on its OWN transport clone; closing
	// it releases that pool BEFORE the server child is killed (LIFO), keeping
	// the package-wide goleak guard green under -bench.
	b.Cleanup(func() { releaseDefaultIdleConns(client) })
	payload := benchPayload{Name: "bench", Value: 42}

	benchWarmupGet(b, func() error {
		_, err := client.R().SetJSONBody(payload).Post("/json")
		return err
	})

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := client.R().SetJSONBody(payload).Post("/json"); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

// BenchmarkWithCodec_JSON_Decode is B5: POST + SetJSONBody + SetResult, i.e.
// the full built-in JSON encode → decode round trip through the codec
// registry. Target allocs/op ≤ 16, CI redline > 22 (14-testing §5.1;
// 12-perf global redline allocs ≤ 16).
func BenchmarkWithCodec_JSON_Decode(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	client := New().SetBaseURL(srvURL)
	// P2-11: the client pools connections on its OWN transport clone; closing
	// it releases that pool BEFORE the server child is killed (LIFO), keeping
	// the package-wide goleak guard green under -bench.
	b.Cleanup(func() { releaseDefaultIdleConns(client) })
	payload := benchPayload{Name: "bench", Value: 42}
	var out benchPayload

	benchWarmupGet(b, func() error {
		_, err := client.R().SetJSONBody(payload).SetResult(&out).Post("/json")
		return err
	})

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		resp, err := client.R().SetJSONBody(payload).SetResult(&out).Post("/json")
		if err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
		if resp.Result() == nil {
			b.Fatalf("iteration %d: SetResult produced no decoded value", i)
		}
	}
	b.StopTimer()
}

// BenchmarkRequestBuilder_Chain is B10 (tracking, no redline): 10 chained
// setters on a fresh Request, builder cost only — nothing is executed, so
// no server process or connection warm-up is involved. CI tracks the
// allocs/op trend (14-testing §5.1 auxiliary table).
func BenchmarkRequestBuilder_Chain(b *testing.B) {
	client := New()
	payload := benchPayload{Name: "bench", Value: 42}
	var result benchPayload
	ctx := context.Background()
	cookie := &http.Cookie{Name: "bench", Value: "1"}

	build := func() *Request {
		return client.R().
			SetHeader("X-One", "1").      // 1
			SetQueryParam("q", "1").      // 2
			SetPathParam("id", "7").      // 3
			SetCookie(cookie).            // 4
			SetBasicAuth("user", "pass"). // 5
			SetContext(ctx).              // 6
			SetTimeout(time.Second).      // 7
			SetResult(&result).           // 8
			SetError(&result).            // 9
			SetJSONBody(payload)          // 10
	}

	benchWarmupGet(b, func() error {
		_ = build()
		return nil
	})

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = build()
	}
	b.StopTimer()
}

// benchStdlibGet performs one bare net/http GET: full body read + close,
// mirroring the resty engine's buffered-body behavior (middleware reads the
// body via io.LimitReader into memory) so the M2 BenchmarkNoHooks_Overhead
// delta comparison stays fair (12-perf §5.1).
func benchStdlibGet(c *http.Client, url string) error {
	resp, err := c.Get(url)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, err = io.ReadAll(resp.Body)
	return err
}

// BenchmarkStdlibBaseline_Get is the bare net/http control baseline: a
// zero-value http.Client (same http.DefaultTransport as a zero-config New())
// issuing the equivalent GET against the same out-of-process server as B1.
// It exists so M2's BenchmarkNoHooks_Overhead can assert allocs delta == 0
// (12-perf §5.1); no allocs redline applies to the baseline itself.
func BenchmarkStdlibBaseline_Get(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	httpClient := &http.Client{}
	url := srvURL + "/ping"
	// The stdlib baseline pools on the GLOBAL http.DefaultTransport: the
	// helper's global sweep releases it (no resty client in this benchmark).
	b.Cleanup(func() { releaseDefaultIdleConns() })

	benchWarmupGet(b, func() error {
		return benchStdlibGet(httpClient, url)
	})

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := benchStdlibGet(httpClient, url); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

// ---------------------------------------------------------------------------
// M2-15: hook, retry, dispatch and codec benchmarks (B3/B4/B6~B9) plus the
// D-23 overhead gate and the parallel tracking benchmark. All network paths
// reuse the out-of-process server infrastructure (D-22); D-23 cross-benchmark
// verdicts are read from a same-round run.
// ---------------------------------------------------------------------------

// benchNoopRequestHookA is a named no-op HK-001 hook (B3/B7). Named functions
// — never closures — keep capture pollution out of the dispatch measurement
// (M2-15 task card, bench-only prefix).
func benchNoopRequestHookA(context.Context, *Request) error { return nil }

// benchNoopRequestHookB is the second named no-op HK-001 hook (B7).
func benchNoopRequestHookB(context.Context, *Request) error { return nil }

// benchNoopResponseHookA is a named no-op HK-002 hook (B3/B7).
func benchNoopResponseHookA(context.Context, *Request, *Response) error { return nil }

// benchNoopResponseHookB is the second named no-op HK-002 hook (B7).
func benchNoopResponseHookB(context.Context, *Request, *Response) error { return nil }

// benchNoopRawRequestHook is a named no-op HK-010 hook (B7).
func benchNoopRawRequestHook(context.Context, *http.Request) error { return nil }

// benchRetryOn5xx is the HK-004 predicate driving B4: retry when the attempt
// produced a 5xx response (the same semantics the retry contract tests use).
func benchRetryOn5xx(_ context.Context, _ *Request, resp *Response, _ error) bool {
	return resp != nil && resp.StatusCode() >= 500
}

// benchExpectOK converts a (resp, err) pair into an error for the warm-up
// helper: transport errors pass through, any non-200 status is reported.
func benchExpectOK(resp *Response, err error) error {
	if err != nil {
		return err
	}
	if resp.StatusCode() != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode())
	}
	return nil
}

// BenchmarkWithHooks_Get is B3 (14-testing §5.1): bare GET with exactly one
// HK-001 and one HK-002 no-op hook registered (named functions). D-23
// verdict, same-round run: allocs delta vs BenchmarkStdlibBaseline_Get ≤ 10
// target, > 14 FAIL — read from the output table, no in-code assert.
func BenchmarkWithHooks_Get(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	client := New().SetBaseURL(srvURL).
		OnBeforeRequest(benchNoopRequestHookA).
		OnAfterResponse(benchNoopResponseHookA)
	// P2-11: the client pools connections on its OWN transport clone; closing
	// it releases that pool BEFORE the server child is killed (LIFO), keeping
	// the package-wide goleak guard green under -bench.
	b.Cleanup(func() { releaseDefaultIdleConns(client) })

	benchWarmupGet(b, func() error {
		_, err := client.R().Get("/ping")
		return err
	})

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := client.R().Get("/ping"); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

// BenchmarkWithRetry_3Attempts is B4 (14-testing §5.1): every logical GET
// runs the full retry loop against the stateful /flaky endpoint of the
// out-of-process server — 500, 500, 200 → exactly 3 attempts (retryCount=2 +
// benchRetryOn5xx), including the drain-and-close of each failed body.
// FixedBackoff(1ms) keeps the two backoff waits at ~2ms per iteration instead
// of the 500ms jittered default (M2-15 task card). The server runs in the
// child process (D-22), so the measured allocs are client-only and stay
// comparable with the stdlib baseline. D-23 verdict, same-round run: allocs
// ≤ 3×BenchmarkStdlibBaseline_Get+12 target, > 3×baseline+24 FAIL — read
// from the output table, no in-code assert.
func BenchmarkWithRetry_3Attempts(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	client := New().SetBaseURL(srvURL).
		SetRetryCount(2).
		SetBackoffFunc(FixedBackoff(time.Millisecond)).
		AddRetryCondition(benchRetryOn5xx)
	// P2-11: the client pools connections on its OWN transport clone; closing
	// it releases that pool BEFORE the server child is killed (LIFO), keeping
	// the package-wide goleak guard green under -bench.
	b.Cleanup(func() { releaseDefaultIdleConns(client) })

	benchWarmupGet(b, func() error {
		resp, err := client.R().Get("/flaky")
		return benchExpectOK(resp, err)
	})

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		resp, err := client.R().Get("/flaky")
		if err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
		if resp.StatusCode() != http.StatusOK {
			b.Fatalf("iteration %d: status %d, expected 200 after 3 attempts (flaky cycle desynchronized?)",
				i, resp.StatusCode())
		}
	}
	b.StopTimer()
}

// errBenchSentinel is the pre-boxed error handed to the notification
// dispatchers of B6. Hoisted to file scope so the interface conversion
// happens exactly once, never inside the measured closure.
var errBenchSentinel = errors.New("bench: sentinel")

// BenchmarkZeroHookDispatch is B6 (14-testing §5.1 auxiliary): direct calls
// into ALL EIGHT engine dispatch entries with a zero-Hook client — HK-001
// dispatchRequestHooks, HK-010 dispatchRawRequestHooks, HK-002
// dispatchResponseHooks, HK-011 dispatchAfterDecodeHooks, HK-004
// evaluateRetryConditions, HK-003 notifyError, HK-005 notifyRetry and HK-006
// notifyPanic. Redline (D-23): allocs == 0, hard-asserted via
// testing.AllocsPerRun so a regression fails the run (CI-decidable), plus
// b.ReportAllocs on the timing loop. 12-perf §1.2/§4.1: the zero-Hook fast
// path is two length checks and a return — no defer, no closure, no
// iterator. All arguments are pre-built outside the measured closure so no
// boxing or request construction is charged to the dispatch itself.
func BenchmarkZeroHookDispatch(b *testing.B) {
	client := New() // zero-Hook client
	req := client.R()
	resp := &Response{}
	httpReq, err := http.NewRequest(http.MethodGet, "http://bench.invalid/", nil)
	if err != nil {
		b.Fatalf("build native request: %v", err)
	}
	ctx := context.Background()
	var recovered any = "bench-recovered" // boxed once, outside the measured path

	dispatchAll := func() error {
		if err := client.dispatchRequestHooks(ctx, req); err != nil {
			return err
		}
		if err := client.dispatchRawRequestHooks(ctx, req, httpReq); err != nil {
			return err
		}
		if err := client.dispatchResponseHooks(ctx, req, resp); err != nil {
			return err
		}
		client.dispatchAfterDecodeHooks(ctx, req, resp, nil, nil)
		if evaluateRetryConditions(ctx, req, resp, errBenchSentinel, nil) {
			return errors.New("zero-condition retry evaluation returned true")
		}
		client.notifyError(ctx, req, resp, errBenchSentinel)
		client.notifyRetry(ctx, req, resp, errBenchSentinel, 1)
		client.notifyPanic(ctx, req, recovered)
		return nil
	}

	// Hard redline: the eight zero-Hook dispatch entries allocate nothing.
	if avg := testing.AllocsPerRun(1000, func() { _ = dispatchAll() }); avg != 0 {
		b.Fatalf("zero-Hook dispatch allocated %.2f allocs/op across the 8 entries (redline == 0)", avg)
	}

	benchWarmupGet(b, func() error { return dispatchAll() })

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := dispatchAll(); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

// BenchmarkFiveHooks_Get is B7 (14-testing §5.1 auxiliary): the same bare GET
// as B1 with five NAMED no-op hooks registered — 2×HK-001, 1×HK-010 and
// 2×HK-002, i.e. five dispatches on the successful-GET path. Named functions
// instead of closures keep capture pollution out of the measurement (M2-15
// task card). D-23 verdict, same-round run: allocs(B7) − allocs(B1) == 0 —
// five-hook dispatch adds nothing over the zero-Hook path; read from the
// output table, no in-code assert.
func BenchmarkFiveHooks_Get(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	client := New().SetBaseURL(srvURL).
		OnBeforeRequest(benchNoopRequestHookA).
		OnBeforeRequest(benchNoopRequestHookB).
		OnRequestBuilt(benchNoopRawRequestHook).
		OnAfterResponse(benchNoopResponseHookA).
		OnAfterResponse(benchNoopResponseHookB)
	// P2-11: the client pools connections on its OWN transport clone; closing
	// it releases that pool BEFORE the server child is killed (LIFO), keeping
	// the package-wide goleak guard green under -bench.
	b.Cleanup(func() { releaseDefaultIdleConns(client) })

	benchWarmupGet(b, func() error {
		_, err := client.R().Get("/ping")
		return err
	})

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := client.R().Get("/ping"); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

// benchPassthroughWrapper is the named HK-007 TransportWrapper for B8: it
// returns a pass-through RoundTripper delegating unchanged to the base. The
// wrapper and its closure are installed once when the transport chain is
// built (12-perf §4.3: chain construction is a one-time sync.Once cost), so
// the steady-state per-request cost is a single extra interface call.
func benchPassthroughWrapper(rt http.RoundTripper) http.RoundTripper {
	return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return rt.RoundTrip(req)
	})
}

// BenchmarkTransportWrapper is B8 (14-testing §5.1 auxiliary): bare GET with
// one passthrough WrapTransport interceptor (HK-007). Tracking only — no
// redline (M2-15 task card); CI follows the allocs/op trend.
func BenchmarkTransportWrapper(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	client := New().SetBaseURL(srvURL).WrapTransport(benchPassthroughWrapper)
	// P2-11: the client pools connections on its OWN transport clone; closing
	// it releases that pool BEFORE the server child is killed (LIFO), keeping
	// the package-wide goleak guard green under -bench.
	b.Cleanup(func() { releaseDefaultIdleConns(client) })

	benchWarmupGet(b, func() error {
		_, err := client.R().Get("/ping")
		return err
	})

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := client.R().Get("/ping"); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

// BenchmarkCodec_Registry_Lookup is B9 (14-testing §5.1 auxiliary): the
// lookupDecoder table hit for the built-in "application/json" decoder.
// Target allocs == 0 — ACHIEVED by the O1 exact-match fast-path (batch D):
// a canonical contentType hits the registry before mime.ParseMediaType runs,
// so the historical M2-15 exemption (ParseMediaType unconditionally allocates
// its parameter map — Go stdlib mime/mediatype.go, "params =
// make(map[string]string)") no longer applies to this benchmark. The hard
// assertion stays ≤ 1 via testing.AllocsPerRun so the parsed fallback
// (parameters/mixed case, 1 alloc with exemption) also passes CI-decidably
// while > 1 remains a regression.
func BenchmarkCodec_Registry_Lookup(b *testing.B) {
	client := New() // built-in JSON codec registered (T-93)
	decoders := client.decoders
	const contentType = "application/json"

	benchWarmupGet(b, func() error {
		dec, codecErr := lookupDecoder(decoders, contentType)
		if codecErr != nil {
			return codecErr
		}
		if dec == nil {
			return errors.New("lookup hit returned a nil decoder")
		}
		return nil
	})

	// Hard redline: 0 target, 1 tolerated (mime.ParseMediaType exemption).
	if avg := testing.AllocsPerRun(1000, func() {
		_, _ = lookupDecoder(decoders, contentType)
	}); avg > 1 {
		b.Fatalf("codec registry lookup allocated %.2f allocs/op (target 0, exemption 1 for mime.ParseMediaType)", avg)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, codecErr := lookupDecoder(decoders, contentType); codecErr != nil {
			b.Fatalf("iteration %d: %v", i, codecErr)
		}
	}
	b.StopTimer()
}

// benchOverheadMaxDelta is the D-23 revised redline for
// BenchmarkNoHooks_Overhead: resty zero-Hook GET allocs minus the bare stdlib
// GET allocs, measured in the SAME round, MUST stay ≤ 6. The original
// 12-perf §5.1 "delta == 0" was revised by D-23 because resty's *Request and
// *Response envelopes plus the body buffering legitimately allocate a small
// constant number of objects per request.
const benchOverheadMaxDelta = 6.0

// BenchmarkNoHooks_Overhead is the D-23 zero-overhead gate: it measures the
// resty zero-Hook GET path and the bare net/http baseline in the same
// process, same round, against the same out-of-process server, and
// hard-asserts allocs(resty) − allocs(stdlib) ≤ benchOverheadMaxDelta via
// testing.AllocsPerRun — comparing two sub-benchmark OUTPUTS is not
// machine-decidable in CI, so the assertion lives in-code (failure = test
// FAIL). Both values and the delta are also exported as bench metrics for
// human inspection; the trailing timing loop tracks the resty path's ns/op.
func BenchmarkNoHooks_Overhead(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	restyClient := New().SetBaseURL(srvURL)
	httpClient := &http.Client{}
	url := srvURL + "/ping"
	// P2-11: the resty client pools on its own clone (close releases it); the
	// helper's global sweep covers the stdlib httpClient. BEFORE the child
	// kill (LIFO).
	b.Cleanup(func() { releaseDefaultIdleConns(restyClient) })

	// Warm up BOTH paths so the pooled keep-alive connection exists before
	// the measured rounds (14-testing §5.2 rule 2).
	benchWarmupGet(b, func() error {
		if _, err := restyClient.R().Get("/ping"); err != nil {
			return err
		}
		return benchStdlibGet(httpClient, url)
	})

	// Same-round AllocsPerRun measurement (D-23): N full round trips per
	// path, averaged. Both paths reuse the warm connection, so the
	// per-iteration alloc counts are steady-state and the delta is stable.
	const runs = 200
	var restyErr, stdlibErr error
	restyAllocs := testing.AllocsPerRun(runs, func() {
		if _, err := restyClient.R().Get("/ping"); err != nil {
			restyErr = err
		}
	})
	stdlibAllocs := testing.AllocsPerRun(runs, func() {
		if err := benchStdlibGet(httpClient, url); err != nil {
			stdlibErr = err
		}
	})
	if restyErr != nil {
		b.Fatalf("resty path failed during overhead measurement: %v", restyErr)
	}
	if stdlibErr != nil {
		b.Fatalf("stdlib path failed during overhead measurement: %v", stdlibErr)
	}

	delta := restyAllocs - stdlibAllocs
	if delta > benchOverheadMaxDelta {
		b.Fatalf("zero-Hook overhead delta %.2f allocs/op > redline %.0f (resty %.2f vs stdlib %.2f)",
			delta, benchOverheadMaxDelta, restyAllocs, stdlibAllocs)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := restyClient.R().Get("/ping"); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()

	// Exported AFTER the timing loop on purpose: b.ResetTimer() deletes
	// user-reported metrics (testing docs), so ReportMetric calls placed
	// before it would be silently dropped from the result line.
	b.ReportMetric(restyAllocs, "resty-allocs")
	b.ReportMetric(stdlibAllocs, "stdlib-allocs")
	b.ReportMetric(delta, "alloc-delta")
}

// BenchmarkParallel_Get is the concurrency tracking benchmark (12-perf §5.1):
// zero-Hook GET under b.RunParallel across GOMAXPROCS goroutines against the
// out-of-process server, verifying no lock-contention degradation on the hot
// path (12-perf §4.3). No redline (M2-15 task card) — the output feeds the
// manual comparison against the single-goroutine ns/op of
// BenchmarkNoHooks_Get. Failures use b.Errorf, never b.Fatalf: FailNow is
// not allowed from a RunParallel worker goroutine.
//
// The client runs on a CLONED transport with a concurrency-sized connection
// pool (12-perf §6.3 rule 1: MaxIdleConnsPerHost SHOULD be raised to 50-100
// for concurrent load; the stdlib default of 2 is "严重不足"). Empirically on
// Windows the untuned default made every worker beyond the two idle slots
// re-dial per request: the churn produced tens of thousands of client-side
// TIME_WAIT sockets within one -benchtime second and exhausted the ephemeral
// port pool, so the NEXT benchmark run's first dial failed with
// WSAEADDRINUSE ("Only one usage of each socket address..."). The tuned pool
// keeps one persistent connection per worker, which is also what makes the
// ns/op comparable to the single-goroutine B1 (measuring resty's hot path,
// not TCP setup). The full real http.Transport path over loopback TCP is
// preserved (12-perf §5.2: no mock transports).
func BenchmarkParallel_Get(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	// Own transport, own cleanup: release the pooled keep-alive connections
	// BEFORE the server child is killed (same LIFO rule as
	// releaseDefaultIdleConns, which does not cover this private transport),
	// keeping the package-wide goleak guard green.
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 4 * runtime.GOMAXPROCS(0)
	b.Cleanup(tr.CloseIdleConnections)

	client := New().SetBaseURL(srvURL).SetTransport(tr)

	benchWarmupGet(b, func() error {
		_, err := client.R().Get("/ping")
		return err
	})

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := client.R().Get("/ping"); err != nil {
				b.Errorf("parallel get: %v", err)
				return
			}
		}
	})
	b.StopTimer()
}

// ---------------------------------------------------------------------------
// ERC2 batch C (B11): streaming-response benchmark. B1~B10 all measure the
// buffered path; B11 is the first same-caliber number for the streaming
// engine branch (SetDoNotParseResponse) — the P0 streaming-timeout fix
// region whose cancel-ownership transfer (heldCancelBody, retry.go
// releaseAttemptCancel + middleware.go execute tail) had no quantified
// anti-regression baseline. Tracking only, no redline (user ruling: no new
// hard-assert gates); baseline values are registered in the B11 comment.
// ---------------------------------------------------------------------------

// benchStreamGet performs one streaming GET against the bench server: the
// request opts into SetDoNotParseResponse(true), the raw body is fully
// consumed (io.Copy to io.Discard) and then closed, mirroring the
// caller-owned lifecycle contract of RawBody (04-conv F08). Consuming AND
// closing both matter for the measurement: a body left unconsumed or
// unclosed would pin the keep-alive connection and blend TCP re-dial cost
// into every op; Close is also what fires the heldCancelBody-wrapped cancel
// chain — the exact code under measurement.
func benchStreamGet(client *Client) error {
	resp, err := client.R().SetDoNotParseResponse(true).Get("/ping")
	if err != nil {
		return err
	}
	body := resp.RawBody()
	if body == nil {
		return errors.New("streaming response carried no raw body")
	}
	_, err = io.Copy(io.Discard, body)
	if cerr := body.Close(); err == nil {
		err = cerr
	}
	return err
}

// BenchmarkStreaming_Get is B11 (tracking only, no redline): the same bare
// zero-Hook GET as B1 — same out-of-process server, same /ping route, same
// 25-byte application/json body — with SetDoNotParseResponse(true) so the
// engine takes the streaming branch: no body buffering
// (bufferResponseBodyTruncated skipped), per-attempt cancel transferred onto
// resp.heldCancel (retry.go releaseAttemptCancel), total cancel appended at
// execute's tail (middleware.go) and the RawBody handed to the caller
// wrapped in heldCancelBody. The consumption contract inside benchStreamGet
// (io.Copy + Close) keeps the connection pooled exactly like B1, so the
// B11 − B1 delta isolates the engine's streaming branch, not connection
// churn.
//
// Registered baseline (Windows loopback, go1.26.x, -benchmem, count=3,
// 2026-12-03, same round as the B1~B10 comparison run):
//
//	B11 allocs/op: 53  (three consecutive count runs: 53/53/53)
//
// Delta bookkeeping vs B1 (same round, B1 = 51 allocs/op):
//
//	B1  buffered : 51 allocs/op
//	B11 streaming: 53 allocs/op  →  streaming increment = +2
//
// Semantics of the increment: the streaming branch adds three allocs — two
// heldCancel slice appends (cap 0→1 and 1→2, retry.go L317 + middleware.go
// L623) plus the heldCancelBody wrapper struct (middleware.go L625) — while
// skipping the buffered branch's body-buffer allocation
// (bufferResponseBodyTruncated on the 25-byte body), netting +2. Any
// future drift beyond ±1 allocs/op on this delta is the regression signal
// this baseline exists to catch.
//
// C1 revision (ERC3, 2026-12-05): releaseAttemptCancel now pre-sizes the
// held-cancel slice for its structural maximum of two entries
// (make([]context.CancelFunc, 0, 2)), so the execute-tail append reslices
// in place instead of growing. The pre-sizing make is the one remaining
// heldCancel allocation (1/req, r3-B11 pprof: releaseAttemptCancel flat
// 1.00), the second growth append is gone (r3-B11 − B11 diff: execute flat
// −1.00/req), and the pin lives in TestStream_HeldCancelSettlement_Allocs
// (stream_timeout_test.go).
//
//	B11 allocs/op: 52  (five consecutive count runs: 52/52/52/52/52)
//	streaming increment = +1  (make + heldCancelBody, minus the skipped
//	buffer allocation)
func BenchmarkStreaming_Get(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	client := New().SetBaseURL(srvURL)
	// P2-11: the client pools connections on its OWN transport clone; closing
	// it releases that pool BEFORE the server child is killed (LIFO), keeping
	// the package-wide goleak guard green under -bench.
	b.Cleanup(func() { releaseDefaultIdleConns(client) })

	benchWarmupGet(b, func() error {
		return benchStreamGet(client)
	})

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := benchStreamGet(client); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}
