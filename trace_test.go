package resty

// TraceInfo contract tests (M3-07).
//
// Assertion SSOT: docs/design/14-testing-strategy.md §3.2.4 (T-131~T-138),
// docs/design/13-observability.md §4 (TraceInfo field semantics, §4.2 enable
// mechanism, §4.4 duration rules incl. the reused-connection zero phases and
// the zero-value safe degradation). Test infrastructure helpers come from
// testutil_test.go (contract C-12); the allocation gate reuses the D-22/D-23
// out-of-process server machinery from benchmark_test.go.
//
// Task-card rulings applied here:
//
//   - D-34a (T-132): the local wall-clock granularity (~0.5ms on this
//     machine) can collapse a fast localhost round trip to Total == 0, so
//     the strict "Total > 0" is replaced by the robust form: Total >= 0 AND
//     evidence that the trace hooks fired (RemoteAddr != nil OR Total > 0).
//
//   - D-34b (T-138): "enabled-vs-disabled allocs delta <= 1" is physically
//     unreachable because httptrace.WithClientTrace itself costs >= 4 allocs
//     in the Go 1.25 stdlib. Revised rubric, hardened for the -race context
//     (see the T-138 doc comment for the measured stdlib-baseline drift):
//     (1) HARD-assert the enabled path allocates strictly more than the
//     disabled path (>= 1, the 13-obs §4.2 +1 alloc/请求 lower bound). This
//     is the race-safe machine-decidable form of "disabled tracing
//     allocates nothing" (关闭=零分配): an unconditional-injection regression
//     equalizes the two windows and fails the gate, as does a silently
//     no-op EnableTraceInfo; (2) the measured enabled delta is LOGGED for
//     gate registration and deliberately NOT asserted against <= 1;
//     (3) the disabled-vs-stdlib envelope delta is LOGGED against the D-23
//     budget for reference only — the budget constant was calibrated on
//     non-race benchmark runs and its authoritative gate remains
//     BenchmarkNoHooks_Overhead.
//
// Clock-granularity discipline (same root cause as D-34a): every duration
// assertion that MUST be strictly positive (T-133 TTFB, T-137 Total
// precondition) is produced against a handler that delays the response by
// trPhaseDelay, comfortably above the ~0.5ms wall-clock granularity, so the
// documented assertion itself stays unchanged and deterministic.

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// trPhaseDelay is the server-side response delay used wherever a strictly
// positive duration assertion (TTFB > 0, Total > 0) must survive the coarse
// local wall-clock granularity (~0.5ms, D-34a). 2ms keeps the worst-case
// quantization error at 25% of the measured interval.
const trPhaseDelay = 2 * time.Millisecond

// trFault500 programs one faultServer call as a plain 500 response
// (14-testing §4.2 fault injection); own-prefix wave-local helper (G-04).
func trFault500(w http.ResponseWriter, _ *http.Request) bool {
	w.WriteHeader(http.StatusInternalServerError)
	return true
}

// trRetryOn5xx is an HK-004 predicate requesting a retry when the attempt
// produced a 5xx response.
func trRetryOn5xx(_ context.Context, _ *Request, resp *Response, _ error) bool {
	return resp != nil && resp.StatusCode() >= 500
}

// trDelayedOK returns a handler that waits trPhaseDelay before answering
// 200 OK, guaranteeing that phase durations measured across the server
// round trip exceed the wall-clock granularity.
func trDelayedOK(w http.ResponseWriter, _ *http.Request) {
	time.Sleep(trPhaseDelay)
	w.WriteHeader(http.StatusOK)
}

// trWarmupGet runs the 10 warm-up iterations mandated by 14-testing §5.2
// rule 2 (prime the connection pool) before any allocation measurement;
// testing.T mirror of benchWarmupGet (which is bound to *testing.B).
func trWarmupGet(t *testing.T, fn func() error) {
	t.Helper()
	for i := 0; i < 10; i++ {
		require.NoErrorf(t, fn(), "warm-up iteration %d", i)
	}
}

// trStartServerProcess re-execs this test binary as the out-of-process
// benchmark server child (TestBenchServerProcess, D-22) and returns its base
// URL. Allocation-measuring tests MUST keep the server out of the measured
// process so server-side allocations never pollute testing.AllocsPerRun
// (same discipline as benchStartServerProcess, which is *testing.B-bound).
//
// Cleanup order is LIFO: callers register releaseDefaultIdleConns AFTER this
// helper so the pooled keep-alive connections are dropped BEFORE the child
// is killed, keeping the package-wide goleak guard (leak_test.go) green.
func trStartServerProcess(t *testing.T) string {
	t.Helper()

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("locate test binary: %v", err)
	}

	cmd := exec.Command(exe, "-test.run", "^"+benchServerTestName+"$")
	cmd.Env = append(os.Environ(), benchServerEnv+"=1")
	cmd.Stderr = os.Stderr // child diagnostics surface in the parent run

	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start server process: %v", err)
	}

	// Readiness handshake: first stdout line is the listener URL. If the
	// child dies first, the pipe closes and ReadString returns an error.
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("server process produced no address: %v", err)
	}
	url := strings.TrimSpace(line)
	if !strings.HasPrefix(url, "http://") {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("server process printed unexpected address %q", url)
	}

	t.Cleanup(func() {
		// Graceful: EOF on stdin makes the child srv.Close() and exit 0.
		_ = stdin.Close()
		// Backstop: force-kill in case the child is wedged; the process may
		// already be gone, so both errors are ignored.
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return url
}

// TestTraceInfo_Disabled_ZeroValues is T-131: without EnableTraceInfo() the
// response TraceInfo MUST be the all-zero value (13-obs §4.1 "仅当
// Request.EnableTraceInfo() 启用时字段非零", §4.2 关闭=不注入 httptrace;
// 11-api §4.4).
func TestTraceInfo_Disabled_ZeroValues(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)

	resp, err := c.R().Get("/") // tracing deliberately NOT enabled
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.Equal(t, TraceInfo{}, resp.TraceInfo(),
		"disabled tracing MUST yield the zero-value TraceInfo (T-131)")
}

// TestTraceInfo_Enabled_TotalNonZero is T-132 under the D-34a revised
// rubric: a fast localhost round trip can land inside one ~0.5ms wall-clock
// tick, so Total == 0 is legitimate on this machine. The robust assertion is
// Total >= 0 AND proof that the trace hooks actually fired, witnessed by
// RemoteAddr != nil (GotConn) or Total > 0 (GetConn + snapshot clock).
func TestTraceInfo_Enabled_TotalNonZero(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)

	resp, err := c.R().EnableTraceInfo().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)

	ti := resp.TraceInfo()
	assert.GreaterOrEqual(t, ti.Total, time.Duration(0),
		"Total MUST never be negative (T-132, D-34a robust form)")
	assert.True(t, ti.RemoteAddr != nil || ti.Total > 0,
		"trace hooks MUST have fired: RemoteAddr != nil or Total > 0 (T-132, D-34a robust form)")
}

// TestTraceInfo_Enabled_FieldsPopulated is T-133: against an httptest.Server
// the phase fields MUST be populated — TCPConnect >= 0, TTFB > 0, Server >= 0
// (14-testing §3.2.4; 13-obs §4.4 SLI table: TTFB = GotFirstResponseByte −
// WroteRequest is the core SLI). The handler delays by trPhaseDelay so the
// strictly-positive TTFB assertion is immune to wall-clock granularity.
func TestTraceInfo_Enabled_FieldsPopulated(t *testing.T) {
	srv := newTestServer(t, trDelayedOK)
	c := newTestClient(t, srv)

	resp, err := c.R().EnableTraceInfo().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)

	ti := resp.TraceInfo()
	assert.GreaterOrEqual(t, ti.TCPConnect, time.Duration(0),
		"TCPConnect MUST be >= 0 (T-133)")
	assert.Greater(t, ti.TTFB, time.Duration(0),
		"TTFB MUST be > 0 for a served request (T-133; %v server delay beats the clock granularity)", trPhaseDelay)
	assert.GreaterOrEqual(t, ti.Server, time.Duration(0),
		"Server MUST be >= 0 (T-133)")
}

// TestTraceInfo_AttemptField is T-134: with two retries before success the
// snapshot MUST carry Attempt == 3, the final 1-based attempt (11-api §4.4;
// 13-obs §4.2 "最终 TraceInfo 反映最后一轮"; attempt base confirmed 1-based
// by hook spec appendix F Q2, same ruling as retry_test.go T-22).
func TestTraceInfo_AttemptField(t *testing.T) {
	srv := newFaultServer(t, trFault500, trFault500) // 500, 500, then 200

	c := newTestClient(t, srv.Server)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(2).
		AddRetryCondition(trRetryOn5xx)

	resp, err := c.R().EnableTraceInfo().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode(),
		"the third attempt MUST succeed (500,500,200)")

	assert.Equal(t, 3, resp.TraceInfo().Attempt,
		"TraceInfo.Attempt MUST reflect the final 1-based attempt (T-134)")
}

// TestTraceInfo_ReusedConnection is T-135: two sequential requests against
// the same server MUST reuse the keep-alive connection on the second one —
// Reused == true — and per 13-obs §4.4 (连接复用时的特殊行为) the skipped
// setup phases DNSLookup/TCPConnect/TLSHandshake are expected to be 0.
func TestTraceInfo_ReusedConnection(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)

	resp1, err := c.R().EnableTraceInfo().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp1)

	resp2, err := c.R().EnableTraceInfo().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp2)

	ti2 := resp2.TraceInfo()
	assert.True(t, ti2.Reused,
		"the second request MUST reuse the pooled keep-alive connection (T-135)")
	// Reused connections skip the setup phases entirely (13-obs §4.4):
	// the DNS/Connect/TLS hooks never fire, so the zero-value degradation
	// (§4.4 "零值时间点计算结果为 0") keeps all three at 0 — expected, not
	// a collection bug.
	assert.Equal(t, time.Duration(0), ti2.DNSLookup,
		"reused connection MUST report DNSLookup == 0 (13-obs §4.4)")
	assert.Equal(t, time.Duration(0), ti2.TCPConnect,
		"reused connection MUST report TCPConnect == 0 (13-obs §4.4)")
	assert.Equal(t, time.Duration(0), ti2.TLSHandshake,
		"reused connection MUST report TLSHandshake == 0 (13-obs §4.4)")
}

// TestTraceInfo_RemoteAddr is T-136: with tracing enabled the GotConn hook
// MUST have populated RemoteAddr (11-api §4.4; 13-obs §4.3 GotConn row).
func TestTraceInfo_RemoteAddr(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)

	resp, err := c.R().EnableTraceInfo().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.NotNil(t, resp.TraceInfo().RemoteAddr,
		"RemoteAddr MUST be non-nil once tracing is enabled (T-136)")
}

// TestTraceInfo_ValueSemantics_Immutable is T-137: TraceInfo() hands out a
// value copy, so mutating the returned struct MUST NOT be observable through
// a second getter call (10-arch §5 pattern 8; 13-obs §4.5 "不可变值拷贝").
// The server delay guarantees the precondition Total > 0, without which the
// immutability assertion would be vacuous (0 == 0).
func TestTraceInfo_ValueSemantics_Immutable(t *testing.T) {
	srv := newTestServer(t, trDelayedOK)
	c := newTestClient(t, srv)

	resp, err := c.R().EnableTraceInfo().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)

	ti := resp.TraceInfo()
	original := ti.Total
	require.Greater(t, original, time.Duration(0),
		"precondition: the delayed response MUST produce a non-zero Total so immutability is observable")

	ti.Total = 0 // mutate the local copy

	assert.Equal(t, original, resp.TraceInfo().Total,
		"mutating the returned copy MUST NOT change the Response snapshot (T-137, value semantics)")
}

// TestTraceInfo_OneAllocPerRequest is T-138 under the D-34b revised rubric,
// measured in the SAME round against the SAME out-of-process server (D-22
// discipline — server-side allocations stay out of the measured process):
//
//  1. disabled-path purity (hard): allocs(trace on) − allocs(trace off)
//     >= 1, the 13-obs §4.2 lower bound (+1 alloc/请求). Both windows share
//     the identical resty envelope, so the delta isolates the tracing
//     machinery: an unconditional-injection regression (disabled paying the
//     ~17-alloc collector cost too) collapses the delta to 0 and fails, as
//     does a silently no-op EnableTraceInfo. This self-baselined form is
//     race-safe; the original "delta <= 1" redline is unreachable per D-34b
//     (httptrace.WithClientTrace costs >= 4 allocs in the Go 1.25 stdlib —
//     measured 17 here).
//  2. measured enabled delta (logged, NOT asserted): registered for the
//     performance gate per D-34b ②.
//  3. envelope reference (logged, NOT asserted): allocs(trace off) −
//     allocs(bare stdlib GET) vs the D-23 budget. The budget constant
//     (benchOverheadMaxDelta) was calibrated on NON-race benchmark runs;
//     under -race instrumentation the stdlib window drifts by ±1 alloc/op
//     with process context (measured 52 standalone vs 51 in the full
//     suite), so hard-asserting it here would be flaky and would duplicate
//     its authoritative carrier, BenchmarkNoHooks_Overhead (12-perf §1
//     envelope budget, non-race bench gate).
func TestTraceInfo_OneAllocPerRequest(t *testing.T) {
	srvURL := trStartServerProcess(t)

	restyClient := New().SetBaseURL(srvURL)
	httpClient := &http.Client{}
	pingURL := srvURL + "/ping"
	// P2-11: the resty client pools on its own transport clone — close it;
	// the helper's global sweep covers the stdlib httpClient. Runs BEFORE
	// the child kill (LIFO).
	t.Cleanup(func() { releaseDefaultIdleConns(restyClient) })

	// Warm up BOTH paths so the pooled keep-alive connections exist before
	// the measured rounds (14-testing §5.2 rule 2).
	trWarmupGet(t, func() error {
		if _, err := restyClient.R().Get("/ping"); err != nil {
			return err
		}
		return benchStdlibGet(httpClient, pingURL)
	})

	// Same-round AllocsPerRun measurement (D-23 pattern): warm connections
	// make the per-iteration counts steady-state.
	const runs = 200
	var disabledErr, stdlibErr, enabledErr error
	allocsDisabled := testing.AllocsPerRun(runs, func() {
		if _, err := restyClient.R().Get("/ping"); err != nil {
			disabledErr = err
		}
	})
	allocsStdlib := testing.AllocsPerRun(runs, func() {
		if err := benchStdlibGet(httpClient, pingURL); err != nil {
			stdlibErr = err
		}
	})
	allocsEnabled := testing.AllocsPerRun(runs, func() {
		if _, err := restyClient.R().EnableTraceInfo().Get("/ping"); err != nil {
			enabledErr = err
		}
	})
	require.NoError(t, disabledErr, "resty trace-off path failed during measurement")
	require.NoError(t, stdlibErr, "stdlib baseline failed during measurement")
	require.NoError(t, enabledErr, "resty trace-on path failed during measurement")

	t.Logf("T-138 allocs/op: stdlib=%.2f disabled=%.2f enabled=%.2f (runs=%d, same round)",
		allocsStdlib, allocsDisabled, allocsEnabled, runs)

	// Gate 1 (hard, D-34b ① race-safe form): the disabled default path
	// carries no tracing machinery — enabling MUST add at least the
	// documented structural allocation (13-obs §4.2 关闭=零分配 / 启用=+1).
	assert.GreaterOrEqual(t, allocsEnabled-allocsDisabled, float64(1),
		"trace-on MUST allocate at least the clientTrace injection; a collapsed delta means the disabled path injects too (T-138; 13-obs §4.2)")

	// D-34b ②: the enabled delta is recorded for gate registration and
	// deliberately NOT asserted against the stale <= 1 redline.
	t.Logf("T-138 enabled delta = %.2f allocs/op (D-34b ②: recorded, not asserted against <= 1)",
		allocsEnabled-allocsDisabled)

	// Envelope reference (logged only — see doc comment item 3): the D-23
	// budget is a non-race benchmark constant and its authoritative gate is
	// BenchmarkNoHooks_Overhead.
	t.Logf("T-138 envelope reference: disabled − stdlib = %.2f allocs/op (D-23 budget %.0f, non-race bench gate)",
		allocsDisabled-allocsStdlib, benchOverheadMaxDelta)
}

// ---------------------------------------------------------------------------
// M3-G coverage wave (cov* prefix): buildClientTrace / snapshot gap closure.
//
// Gap analysis (go tool cover -func): buildClientTrace 76.5% — the four
// setup-phase closures (DNSStart/DNSDone/TLSHandshakeStart/TLSHandshakeDone)
// never fire against the loopback httptest servers, because 127.0.0.1 URLs
// skip DNS resolution and plain HTTP skips TLS; snapshot 84.6% — the
// DNSLookup and TLSHandshake computation arms never saw both endpoints
// stamped (same root cause). The offline discipline (零外网) forbids real
// DNS, so the closures are driven directly below — they are the production
// closures, invoked exactly as net/http would (no mocks of library code).
// ---------------------------------------------------------------------------

// TestCovClientTrace_AllHookClosures drives every mapped httptrace closure
// of buildClientTrace and then pins each positive computation arm of
// snapshot with controlled timestamps (13-obs §4.3 hook table, §4.4
// duration rules). Direct invocation keeps the arm assertions exact: the
// wall-clock granularity (D-34a, ~0.5ms) would collapse back-to-back
// time.Now() stamps to zero durations, so after proving every closure
// stamped its atomic field, the fields are overwritten with deterministic
// unix-nano values and snapshot MUST compute done−start per phase.
func TestCovClientTrace_AllHookClosures(t *testing.T) {
	// A real net.Conn (in-memory pipe) feeds the GotConn metadata closure;
	// net.Pipe spawns no goroutines, so the goleak guard stays green.
	conn, peer := net.Pipe()
	t.Cleanup(func() { _ = conn.Close(); _ = peer.Close() })

	tr := &clientTrace{attempt: 2}
	ct := tr.buildClientTrace()
	require.NotNil(t, ct, "buildClientTrace MUST hand out the embedded hook table")

	// Fire all 11 mapped hooks (13-obs §4.3); the 5 unmapped ones stay nil
	// by design (buildClientTrace GoDoc) and are never invoked.
	ct.GetConn("resty.invalid:443")
	ct.DNSStart(httptrace.DNSStartInfo{Host: "resty.invalid"})
	ct.DNSDone(httptrace.DNSDoneInfo{})
	ct.ConnectStart("tcp", "127.0.0.1:443")
	ct.ConnectDone("tcp", "127.0.0.1:443", nil)
	ct.TLSHandshakeStart()
	ct.TLSHandshakeDone(tls.ConnectionState{}, nil)
	ct.GotConn(httptrace.GotConnInfo{
		Conn: conn, Reused: true, WasIdle: true, IdleTime: 5 * time.Millisecond,
	})
	ct.WroteHeaders()
	ct.WroteRequest(httptrace.WroteRequestInfo{})
	ct.GotFirstResponseByte()

	// Every closure MUST have stamped its state (zero = never fired).
	assert.NotZero(t, tr.getConnAt.Load(), "GetConn closure MUST record a timestamp")
	assert.NotZero(t, tr.dnsStartAt.Load(), "DNSStart closure MUST record a timestamp")
	assert.NotZero(t, tr.dnsDoneAt.Load(), "DNSDone closure MUST record a timestamp")
	assert.NotZero(t, tr.connectStartAt.Load(), "ConnectStart closure MUST record a timestamp")
	assert.NotZero(t, tr.connectDoneAt.Load(), "ConnectDone closure MUST record a timestamp")
	assert.NotZero(t, tr.tlsStartAt.Load(), "TLSHandshakeStart closure MUST record a timestamp")
	assert.NotZero(t, tr.tlsDoneAt.Load(), "TLSHandshakeDone closure MUST record a timestamp")
	assert.NotZero(t, tr.wroteHeadersAt.Load(), "WroteHeaders closure MUST record a timestamp")
	assert.NotZero(t, tr.wroteRequestAt.Load(), "WroteRequest closure MUST record a timestamp")
	assert.NotZero(t, tr.ttfbAt.Load(), "GotFirstResponseByte closure MUST record a timestamp")
	assert.True(t, tr.reused, "GotConn closure MUST copy Reused")
	assert.True(t, tr.wasIdle, "GotConn closure MUST copy WasIdle")
	assert.Equal(t, 5*time.Millisecond, tr.idleTime, "GotConn closure MUST copy IdleTime")
	require.NotNil(t, tr.remoteAddr, "GotConn closure MUST copy RemoteAddr from a non-nil Conn")
	assert.Equal(t, conn.RemoteAddr(), tr.remoteAddr)

	// Controlled stamps → exact duration arms of snapshot (see doc comment).
	tr.dnsStartAt.Store(1_000)
	tr.dnsDoneAt.Store(1_500)
	tr.connectStartAt.Store(2_000)
	tr.connectDoneAt.Store(2_600)
	tr.tlsStartAt.Store(3_000)
	tr.tlsDoneAt.Store(3_700)
	tr.wroteRequestAt.Store(4_000)
	tr.ttfbAt.Store(4_900)
	tr.getConnAt.Store(500) // unix 500ns → Total = now − 500ns, always > 0

	info := tr.snapshot()
	assert.Equal(t, 500*time.Nanosecond, info.DNSLookup,
		"snapshot MUST compute DNSDone−DNSStart when both endpoints are stamped (13-obs §4.4)")
	assert.Equal(t, 600*time.Nanosecond, info.TCPConnect,
		"snapshot MUST compute ConnectDone−ConnectStart")
	assert.Equal(t, 700*time.Nanosecond, info.TLSHandshake,
		"snapshot MUST compute TLSHandshakeDone−TLSHandshakeStart")
	assert.Equal(t, 900*time.Nanosecond, info.TTFB,
		"snapshot MUST compute GotFirstResponseByte−WroteRequest")
	assert.Equal(t, info.TTFB, info.Server, "Server mirrors TTFB (13-obs §4.4 simplified model)")
	assert.Greater(t, info.Total, time.Duration(0),
		"Total = now − GetConn MUST be positive with GetConn stamped in the past")
	assert.Equal(t, 2, info.Attempt, "snapshot MUST stamp the engine-assigned attempt (T-134)")
	assert.True(t, info.Reused)
	assert.True(t, info.WasIdle)
	assert.Equal(t, 5*time.Millisecond, info.IdleTime)
	assert.Equal(t, conn.RemoteAddr(), info.RemoteAddr)
}

// TestCovTraceInfo_TLSPhases closes the same gap from the wire side: a fresh
// HTTPS connection to the local httptest TLS server MUST fire the TLS
// handshake closures through the real transport (13-obs §4.3
// TLSHandshakeStart/Done rows), and the second request on the reused
// connection MUST skip them — the TLSHandshake zero-value degradation of
// §4.4 (same semantics as T-135, extended to the TLS phase).
func TestCovTraceInfo_TLSPhases(t *testing.T) {
	srv := newTestTLSServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())

	c := New().SetBaseURL(srv.URL)
	c.SetTLSClientConfig(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}) //nolint:gosec // test-only trust anchor for the local httptest TLS server
	t.Cleanup(func() {
		// Release the private connection pool created for cfg (goleak).
		if tr, ok := c.httpClient.Transport.(*http.Transport); ok {
			tr.CloseIdleConnections()
		}
	})

	resp1, err := c.R().EnableTraceInfo().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp1)
	ti1 := resp1.TraceInfo()
	assert.False(t, ti1.Reused, "the first request MUST open a fresh TLS connection")
	require.NotNil(t, ti1.RemoteAddr, "GotConn MUST have fired on the fresh connection (T-136)")
	// A loopback handshake can collapse to 0 at the wall-clock granularity
	// (D-34a), so the wire-level assertion is >= 0; the closure firing itself
	// is pinned exactly by TestCovClientTrace_AllHookClosures.
	assert.GreaterOrEqual(t, ti1.TLSHandshake, time.Duration(0))

	resp2, err := c.R().EnableTraceInfo().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp2)
	ti2 := resp2.TraceInfo()
	assert.True(t, ti2.Reused, "the second request MUST reuse the pooled TLS connection")
	assert.Equal(t, time.Duration(0), ti2.TLSHandshake,
		"a reused connection skips the TLS hooks → zero-value degradation (13-obs §4.4)")
}

// TestCovClientTrace_SnapshotClockRegression is the batch-C C4 pin: the
// httptrace stamps are wall-clock UnixNano (the monotonic reading does not
// survive the atomic int64 store), so a clock stepped backwards between two
// hooks used to surface as a NEGATIVE phase duration. Every done <= start
// pair MUST degrade to 0 — the same value a hook that never fired reports
// (13-obs §4.4 zero-value degradation; cf. the monotonic-clock discipline of
// Response.Elapsed in middleware.go, which the UnixNano storage cannot use).
// Controlled stamps follow the TestCovClientTrace_AllHookClosures pattern.
func TestCovClientTrace_SnapshotClockRegression(t *testing.T) {
	tr := &clientTrace{attempt: 1}
	// done < start on every phase (clock-regression form).
	tr.dnsStartAt.Store(2_000)
	tr.dnsDoneAt.Store(1_000)
	tr.connectStartAt.Store(2_600)
	tr.connectDoneAt.Store(2_000)
	tr.tlsStartAt.Store(3_700)
	tr.tlsDoneAt.Store(3_000)
	tr.wroteRequestAt.Store(4_900)
	tr.ttfbAt.Store(4_000)
	// GetConn stamped in the future → Total would go negative as well.
	tr.getConnAt.Store(time.Now().UnixNano() + int64(time.Hour))

	info := tr.snapshot()
	assert.Zero(t, info.DNSLookup, "a done<start pair degrades to 0, never negative (batch-C C4)")
	assert.Zero(t, info.TCPConnect, "a done<start pair degrades to 0, never negative")
	assert.Zero(t, info.TLSHandshake, "a done<start pair degrades to 0, never negative")
	assert.Zero(t, info.TTFB, "a done<start pair degrades to 0, never negative")
	assert.Zero(t, info.Server, "Server mirrors TTFB (13-obs §4.4)")
	assert.Zero(t, info.Total, "a GetConn stamp in the future degrades Total to 0")

	// done == start is the boundary of the new guard: 0 as well (unchanged
	// semantics — the old done-start subtraction also yielded 0 there).
	tr.dnsStartAt.Store(5_000)
	tr.dnsDoneAt.Store(5_000)
	assert.Zero(t, tr.snapshot().DNSLookup, "equal endpoints read 0")
}
