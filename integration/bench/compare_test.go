//go:build bench_compare

// Competitive client benchmarks (20-roadmap §6.1/§6.2 acceptance #7,
// 12-perf §5.2/§5.4, 14-testing §5.4): bare stdlib vs go-resty v3 vs
// imroc/req v3 vs this repository's resty, on the two headline scenarios
// aligned with the core B1/B2 calibers — simple GET (body fully read) and
// POST + JSON body encode (no decode).
//
// Measurement rules (12-perf §5.2):
//   - every benchmark talks to the SAME out-of-process httptest server
//     topology as the core benchmark_test.go (D-22 re-exec): the server runs
//     in a child process, so testing.B counts client-side allocations only;
//   - full http.Transport path over loopback TCP, no mock transports;
//   - each library in its own recommended configuration (README-idiomatic
//     minimal setup, no extreme tuning, no deliberate feature crippling);
//   - 10 warm-up iterations before b.ResetTimer(), b.ReportAllocs() always;
//   - official runs: go test -tags bench_compare -bench=. -benchmem
//     -count=10 -benchtime=2s.
//
// Body-read caliber: all four clients read the full response body on both
// scenarios. go-resty v3 and this resty buffer the body automatically;
// req v3 reads lazily, so the benchmark calls resp.ToBytes() explicitly —
// this also keeps HTTP keep-alive connection reuse identical across clients.
//
// Run instructions live in doc.go (package bench).

package bench

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"github.com/imroc/req/v3"
	resty "github.com/shengyanli1982/resty"
	goresty "resty.dev/v3"
)

// benchServerEnv marks the re-exec'd child process that hosts the
// out-of-process benchmark server (same D-22 pattern as the core package,
// distinct env name so both test binaries can coexist on one machine).
const benchServerEnv = "RESTY_BENCH_COMPARE_SERVER"

// benchServerTestName is the test that runs the server inside the child
// process; it skips everywhere else so plain `go test` runs are unaffected.
const benchServerTestName = "TestBenchServerProcess"

// benchPayload is the small JSON document used by the POST benchmarks —
// identical shape to the core package's B2 payload so cross-suite numbers
// stay comparable.
type benchPayload struct {
	Name  string `json:"name"`
	Value int    `json:"value"`
}

// benchJSONHandler drains any request body and replies 200 with a fixed
// application/json document (same wire shape as the core package's server),
// so encode/decode-side benchmarks measure the client path, not server work.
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
// child test binary. Protocol (identical to the core package):
//
//   - readiness: the listener URL is printed as the first stdout line;
//   - lifetime: the child blocks copying stdin until EOF — the parent closing
//     the pipe during cleanup, or the parent dying (OS pipe teardown), so the
//     server can never be orphaned on any platform, Windows included;
//   - teardown: srv.Close() drops the listener and all keep-alive conns.
//
// Outside the child (env unset) the test skips.
func TestBenchServerProcess(t *testing.T) {
	if os.Getenv(benchServerEnv) != "1" {
		t.Skip("internal: runs only inside the re-exec'd benchmark server process")
	}

	srv := httptest.NewServer(benchJSONHandler())
	// Unbuffered write; the parent reads exactly this first line.
	_, _ = io.WriteString(os.Stdout, srv.URL+"\n")

	// Block until stdin closes: normal parent cleanup or parent death.
	_, _ = io.Copy(io.Discard, os.Stdin)
	srv.Close()
}

// benchStartServerProcess re-execs this test binary as a child process that
// serves benchJSONHandler on a loopback httptest server and returns the base
// URL. The child is terminated via b.Cleanup (stdin close + Kill + Wait), so
// no server process outlives a benchmark.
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

	// Readiness handshake: first stdout line is the listener URL.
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
		// Graceful: EOF on stdin makes the child srv.Close() and exit.
		_ = stdin.Close()
		// Backstop: force-kill in case the child is wedged.
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return url
}

// releaseDefaultIdleConns drops pooled keep-alive connections held by
// http.DefaultTransport (used by the stdlib client and by this repo's
// zero-config resty client). Registered AFTER benchStartServerProcess so
// LIFO cleanup releases connections BEFORE the server child is killed.
func releaseDefaultIdleConns() {
	if tr, ok := http.DefaultTransport.(*http.Transport); ok {
		tr.CloseIdleConnections()
	}
}

// benchWarmup runs the 10 warm-up iterations mandated by 12-perf §5.2
// (prime the connection pool) before b.ResetTimer().
func benchWarmup(b *testing.B, fn func() error) {
	b.Helper()
	for i := 0; i < 10; i++ {
		if err := fn(); err != nil {
			b.Fatalf("warm-up iteration %d: %v", i, err)
		}
	}
}

// ---------------------------------------------------------------------------
// Bare stdlib — zero-value http.Client (http.DefaultTransport), full body
// read + close on both scenarios; POST encodes with encoding/json directly.
// ---------------------------------------------------------------------------

func stdlibGet(c *http.Client, url string) error {
	resp, err := c.Get(url)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, err = io.ReadAll(resp.Body)
	return err
}

func stdlibPostJSON(c *http.Client, url string, payload benchPayload) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	resp, err := c.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, err = io.ReadAll(resp.Body)
	return err
}

func BenchmarkCompare_Stdlib_Get(b *testing.B) {
	srvURL := benchStartServerProcess(b)
	b.Cleanup(releaseDefaultIdleConns)

	c := &http.Client{}
	url := srvURL + "/ping"

	benchWarmup(b, func() error { return stdlibGet(c, url) })

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := stdlibGet(c, url); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

func BenchmarkCompare_Stdlib_PostJSON(b *testing.B) {
	srvURL := benchStartServerProcess(b)
	b.Cleanup(releaseDefaultIdleConns)

	c := &http.Client{}
	url := srvURL + "/json"
	payload := benchPayload{Name: "bench", Value: 42}

	benchWarmup(b, func() error { return stdlibPostJSON(c, url, payload) })

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := stdlibPostJSON(c, url, payload); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

// ---------------------------------------------------------------------------
// This repository's resty — zero-Hook default configuration (New() +
// SetBaseURL), body buffered automatically; POST encodes via SetJSONBody.
// Same call shape as the core B1/B2 benchmarks.
// ---------------------------------------------------------------------------

func BenchmarkCompare_Resty_Get(b *testing.B) {
	srvURL := benchStartServerProcess(b)
	b.Cleanup(releaseDefaultIdleConns)

	c := resty.New().SetBaseURL(srvURL)

	benchWarmup(b, func() error {
		_, err := c.R().Get("/ping")
		return err
	})

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := c.R().Get("/ping"); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

func BenchmarkCompare_Resty_PostJSON(b *testing.B) {
	srvURL := benchStartServerProcess(b)
	b.Cleanup(releaseDefaultIdleConns)

	c := resty.New().SetBaseURL(srvURL)
	payload := benchPayload{Name: "bench", Value: 42}

	benchWarmup(b, func() error {
		_, err := c.R().SetJSONBody(payload).Post("/json")
		return err
	})

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := c.R().SetJSONBody(payload).Post("/json"); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

// ---------------------------------------------------------------------------
// go-resty v3 (resty.dev/v3) — README-idiomatic recommended configuration:
// resty.New() + SetBaseURL, R().Get / R().SetBody(struct).Post. The response
// body is buffered automatically by its default middleware chain (readAll in
// middleware.go); SetBody with a struct marshals to JSON and sets the
// Content-Type automatically (request.go inferContentType logic).
// ---------------------------------------------------------------------------

// goRestyGet issues one go-resty v3 GET and consumes the response body.
// v3 semantics (source-verified, resty.dev/v3 rc.4): Response.Body is an
// io.ReadCloser and the default AutoParse middleware only drains it when a
// Result target is set; the idiomatic caller-side read is resp.Bytes()
// (lazily reads + closes). Consuming the body keeps keep-alive connection
// reuse alive — without it every request re-dials (pprof: DialContext 51%
// of CPU) and the comparison would be unfair to go-resty.
func goRestyGet(c *goresty.Client) error {
	resp, err := c.R().Get("/ping")
	if err != nil {
		return err
	}
	if !resp.IsStatusSuccess() {
		return errBenchStatus(resp.StatusCode())
	}
	_ = resp.Bytes()
	return nil
}

// goRestyPostJSON issues one go-resty v3 POST with a struct body (auto JSON
// marshal + Content-Type) and consumes the response body, same caliber as
// goRestyGet.
func goRestyPostJSON(c *goresty.Client, payload benchPayload) error {
	resp, err := c.R().SetBody(payload).Post("/json")
	if err != nil {
		return err
	}
	if !resp.IsStatusSuccess() {
		return errBenchStatus(resp.StatusCode())
	}
	_ = resp.Bytes()
	return nil
}

func BenchmarkCompare_GoRestyV3_Get(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	c := goresty.New().SetBaseURL(srvURL)
	b.Cleanup(func() { c.Close() })

	benchWarmup(b, func() error { return goRestyGet(c) })

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := goRestyGet(c); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

func BenchmarkCompare_GoRestyV3_PostJSON(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	c := goresty.New().SetBaseURL(srvURL)
	b.Cleanup(func() { c.Close() })
	payload := benchPayload{Name: "bench", Value: 42}

	benchWarmup(b, func() error { return goRestyPostJSON(c, payload) })

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := goRestyPostJSON(c, payload); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

// ---------------------------------------------------------------------------
// imroc/req v3 — README-idiomatic recommended configuration: req.C() +
// SetBaseURL, R().Get / R().SetBody(struct).Post. SetBody with a struct goes
// through handleMarshalBody → jsonMarshal + SetBodyJsonBytes (JSON content
// type set automatically). The response body is lazily read, so ToBytes() is
// called explicitly to match the other clients' full-body-read caliber and to
// keep keep-alive connection reuse identical.
// ---------------------------------------------------------------------------

func reqGet(c *req.Client) error {
	resp, err := c.R().Get("/ping")
	if err != nil {
		return err
	}
	if resp.Err != nil {
		return resp.Err
	}
	if _, err = resp.ToBytes(); err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return errBenchStatus(resp.StatusCode)
	}
	return nil
}

func reqPostJSON(c *req.Client, payload benchPayload) error {
	resp, err := c.R().SetBody(payload).Post("/json")
	if err != nil {
		return err
	}
	if resp.Err != nil {
		return resp.Err
	}
	if _, err = resp.ToBytes(); err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return errBenchStatus(resp.StatusCode)
	}
	return nil
}

func BenchmarkCompare_ReqV3_Get(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	c := req.C().SetBaseURL(srvURL)

	benchWarmup(b, func() error { return reqGet(c) })

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := reqGet(c); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

func BenchmarkCompare_ReqV3_PostJSON(b *testing.B) {
	srvURL := benchStartServerProcess(b)

	c := req.C().SetBaseURL(srvURL)
	payload := benchPayload{Name: "bench", Value: 42}

	benchWarmup(b, func() error { return reqPostJSON(c, payload) })

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := reqPostJSON(c, payload); err != nil {
			b.Fatalf("iteration %d: %v", i, err)
		}
	}
	b.StopTimer()
}

// errBenchStatus reports an unexpected HTTP status as an error so warm-up
// failures fail fast with a clear message.
func errBenchStatus(code int) error {
	return errors.New("unexpected status " + strconv.Itoa(code))
}
