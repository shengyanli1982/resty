package resty

// Performance benchmarks, M1 scope only (14-testing §5.1/§5.2, 12-perf §5):
//
//	B1  BenchmarkNoHooks_Get           bare GET, no Hook, no SetResult   allocs ≤ 8  (redline > 12)
//	B2  BenchmarkNoHooks_PostJSON      POST + JSON body encode, no Hook  allocs ≤ 15 (redline > 20)
//	B5  BenchmarkWithCodec_JSON_Decode POST + SetResult + JSON decode    allocs ≤ 16 (redline > 22)
//	B10 BenchmarkRequestBuilder_Chain  10 chained setters, tracking only (no redline)
//	    BenchmarkStdlibBaseline_Get    bare net/http control on the same server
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
// BenchmarkNoHooks_Overhead (12-perf §5.1: allocs delta MUST == 0). D-21:
// resty's zero-config path performs no context injection, so the bare
// http.Client comparison is apples-to-apples.
//
// Measurement rules (14-testing §5.2): 10 warm-up iterations before
// b.ResetTimer(); b.ReportAllocs() always; -benchtime/-count are supplied
// externally (SHOULD -benchtime=2s -count=10 for official runs). Benchmarks
// MUST NOT run under -race (14-testing §2.5: race runs cover tests only).
//
// M2-15: hook/retry benchmarks land here (B3/B4/B6~B9)

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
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
// the client path, not server work.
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

// TestBenchServerProcess hosts the benchmark HTTP server inside a re-exec'd
// child test binary (D-22). Protocol:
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

	srv := httptest.NewServer(benchJSONHandler())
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
// Cleanup order is LIFO: callers register releaseDefaultIdleConns AFTER
// this helper so the client-side idle keep-alive connections pooled in
// http.DefaultTransport are dropped BEFORE the child is killed, keeping the
// package-wide goleak guard (leak_test.go) green under -bench.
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
	b.Cleanup(releaseDefaultIdleConns)

	client := New().SetBaseURL(srvURL)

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
	b.Cleanup(releaseDefaultIdleConns)

	client := New().SetBaseURL(srvURL)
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
	b.Cleanup(releaseDefaultIdleConns)

	client := New().SetBaseURL(srvURL)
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
	b.Cleanup(releaseDefaultIdleConns)

	httpClient := &http.Client{}
	url := srvURL + "/ping"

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
