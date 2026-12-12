package resty

import (
	"crypto/tls"
	"net"
	"net/http/httptrace"
	"sync/atomic"
	"time"
)

// TraceInfo is an immutable value snapshot of the per-request timing
// breakdown collected through net/http/httptrace (13-obs §4.1, 11-api §4.4).
// All fields stay zero unless the request enabled tracing via
// (*Request).EnableTraceInfo; on retried requests the snapshot reflects the
// final attempt. The value-type design avoids pointer escaping and
// concurrent read/write hazards: httptrace callbacks write atomic fields of
// the internal clientTrace while the request runs, and the engine copies a
// finished snapshot into Response.traceInfo, which users then read without
// synchronization (10-arch §5 pattern 8).
type TraceInfo struct {
	// Phase durations.
	DNSLookup    time.Duration // DNS resolution time (DNSStart → DNSDone)
	TCPConnect   time.Duration // TCP connection time (ConnectStart → ConnectDone)
	TLSHandshake time.Duration // TLS handshake time (TLSHandshakeStart → TLSHandshakeDone)
	Server       time.Duration // server processing time (simplified model: Server == TTFB; 13-obs §4.4)
	TTFB         time.Duration // time to first byte (GotFirstResponseByte − WroteRequest)
	Total        time.Duration // total time (GetConn → body close)

	// Connection metadata.
	Attempt    int           // current attempt (1-based)
	Reused     bool          // connection was reused (GotConnInfo.Reused)
	WasIdle    bool          // reused connection came from the idle pool (GotConnInfo.WasIdle)
	IdleTime   time.Duration // time the idle connection waited in the pool (GotConnInfo.IdleTime)
	RemoteAddr net.Addr      // remote address (GotConnInfo.Conn.RemoteAddr())
}

// clientTrace collects the httptrace callbacks of a single request attempt
// (13-obs §4.2–§4.4). Each traced request MUST use its own instance — it
// carries per-request atomic state and MUST NOT be pooled or reused.
//
// Concurrency contract (R5): the net/http transport may invoke the hooks
// from different goroutines, so every timestamp is stored as unix nanos in
// an atomic.Int64. The GotConn metadata fields (reused/wasIdle/idleTime/
// remoteAddr) are plain values: GotConn fires exactly once, after the
// connection is obtained and before the request is written, while
// snapshot() runs only after RoundTrip returns — the transport's internal
// synchronization establishes the happens-before edge (13-obs §4.3).
//
// Allocation budget (G-08, T-138): the httptrace.ClientTrace hook table is
// embedded by value, so the &clientTrace{} constructed by the engine is the
// single structural allocation per traced request; buildClientTrace hands
// out a pointer into it without allocating another ClientTrace. When
// tracing is disabled the engine never constructs a clientTrace at all.
type clientTrace struct {
	// ct is the hook table injected into the request context via
	// httptrace.WithClientTrace; embedded by value (see type doc).
	ct httptrace.ClientTrace

	// Timestamps (unix nanos, atomic). A zero value means the hook never
	// fired — e.g. DNS/TCP/TLS hooks are skipped on a reused connection,
	// which safely degrades the computed durations to 0 (13-obs §4.4).
	getConnAt      atomic.Int64 // GetConn: marks the start of Total
	dnsStartAt     atomic.Int64 // DNSStart
	dnsDoneAt      atomic.Int64 // DNSDone
	connectStartAt atomic.Int64 // ConnectStart (DualStack may fire multiple times; last write wins)
	connectDoneAt  atomic.Int64 // ConnectDone
	tlsStartAt     atomic.Int64 // TLSHandshakeStart
	tlsDoneAt      atomic.Int64 // TLSHandshakeDone
	wroteHeadersAt atomic.Int64 // WroteHeaders: marks the write phase complete; collected for future use, not consumed by snapshot (13-obs §4.4)
	wroteRequestAt atomic.Int64 // WroteRequest: TTFB baseline
	ttfbAt         atomic.Int64 // GotFirstResponseByte

	// Connection metadata, written once by the GotConn hook (see type doc).
	reused     bool
	wasIdle    bool
	idleTime   time.Duration
	remoteAddr net.Addr

	// attempt is the 1-based attempt number. The engine assigns it before
	// RoundTrip starts (single writer, no concurrency) so that snapshot()
	// can stamp TraceInfo.Attempt (T-134).
	attempt int
}

// buildClientTrace wires the httptrace hook table and returns a pointer to
// the embedded ClientTrace, ready for httptrace.WithClientTrace (13-obs
// §4.2). Of the 16 httptrace hooks, 11 are mapped per the 13-obs §4.3 table;
// the remaining 5 (PutIdleConn, Got100Continue, Got1xxResponse,
// WroteHeaderField, Wait100Continue) carry no TraceInfo field and are
// deliberately left nil — the transport skips nil hooks at zero cost.
func (t *clientTrace) buildClientTrace() *httptrace.ClientTrace {
	t.ct = httptrace.ClientTrace{
		GetConn: func(string) {
			t.getConnAt.Store(time.Now().UnixNano())
		},
		GotConn: func(info httptrace.GotConnInfo) {
			t.reused = info.Reused
			t.wasIdle = info.WasIdle
			t.idleTime = info.IdleTime
			if info.Conn != nil {
				t.remoteAddr = info.Conn.RemoteAddr()
			}
		},
		DNSStart: func(httptrace.DNSStartInfo) {
			t.dnsStartAt.Store(time.Now().UnixNano())
		},
		DNSDone: func(httptrace.DNSDoneInfo) {
			t.dnsDoneAt.Store(time.Now().UnixNano())
		},
		ConnectStart: func(_, _ string) {
			t.connectStartAt.Store(time.Now().UnixNano())
		},
		ConnectDone: func(_, _ string, _ error) {
			t.connectDoneAt.Store(time.Now().UnixNano())
		},
		TLSHandshakeStart: func() {
			t.tlsStartAt.Store(time.Now().UnixNano())
		},
		TLSHandshakeDone: func(_ tls.ConnectionState, _ error) {
			t.tlsDoneAt.Store(time.Now().UnixNano())
		},
		WroteHeaders: func() {
			t.wroteHeadersAt.Store(time.Now().UnixNano())
		},
		WroteRequest: func(httptrace.WroteRequestInfo) {
			t.wroteRequestAt.Store(time.Now().UnixNano())
		},
		GotFirstResponseByte: func() {
			t.ttfbAt.Store(time.Now().UnixNano())
		},
	}
	return &t.ct
}

// snapshot computes the immutable TraceInfo value from the collected
// timestamps (13-obs §4.4). Durations are only computed when both endpoints
// of a phase were recorded AND done > start, so hooks that never fired — the
// norm on reused connections (DNS/TCP/TLS) or plain HTTP (TLS) — degrade to
// zero values instead of garbage (T-135). The done > start guard (batch-C
// C4) also covers a wall-clock stepped backwards between two hooks: the
// stamps are UnixNano values whose monotonic reading is lost through the
// atomic int64 store (unlike Response.Elapsed in middleware.go), so an
// out-of-order pair degrades to 0 — the same value an unfired hook reports —
// instead of a negative duration. Total is measured from GetConn to the
// moment snapshot runs, i.e. after RoundTrip returned and the body was
// buffered, which approximates the body-close endpoint of the SLI formula.
func (t *clientTrace) snapshot() TraceInfo {
	info := TraceInfo{
		Reused:     t.reused,
		WasIdle:    t.wasIdle,
		IdleTime:   t.idleTime,
		RemoteAddr: t.remoteAddr,
		Attempt:    t.attempt,
	}

	if start, done := t.dnsStartAt.Load(), t.dnsDoneAt.Load(); start > 0 && done > start {
		info.DNSLookup = time.Duration(done - start)
	}
	if start, done := t.connectStartAt.Load(), t.connectDoneAt.Load(); start > 0 && done > start {
		info.TCPConnect = time.Duration(done - start)
	}
	if start, done := t.tlsStartAt.Load(), t.tlsDoneAt.Load(); start > 0 && done > start {
		info.TLSHandshake = time.Duration(done - start)
	}
	if ttfb, wroteReq := t.ttfbAt.Load(), t.wroteRequestAt.Load(); wroteReq > 0 && ttfb > wroteReq {
		info.TTFB = time.Duration(ttfb - wroteReq)
	}
	// Simplified server model: the first response byte marks the end of
	// server processing (13-obs §4.4).
	info.Server = info.TTFB
	if getConn := t.getConnAt.Load(); getConn > 0 {
		if total := time.Now().UnixNano() - getConn; total > 0 {
			info.Total = time.Duration(total)
		}
	}

	return info
}
