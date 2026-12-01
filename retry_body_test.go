package resty

// Retry body buffering & replay contract tests (M2-12).
//
// Assertion SSOT: docs/design/14-testing-strategy.md §3.2.5 (T-139~T-146)
// and hook spec §9.1 (T-51), §5.4.2 (drain limits), §5.4.4 (GetBody
// replayability, pre-retry drain, HK-010 body invariant), §3.2.4; 10-arch
// §4.2 (bodyBytes replay buffer) and §4.8 (drainAndClose 256KiB cap);
// 11-api §3.2 (SetBodyStream → ErrBodyStreamNoRetry).
//
// Shared wave-local helpers (retry12 prefix) live in retry_test.go, the
// sibling file of the same M2-12 task. Timing discipline per task card:
// FixedBackoff(time.Millisecond) for sequencing, tolerance bands for
// durations.

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// retry12Payload is the struct body used by the replay tests (T-139/T-140).
type retry12Payload struct {
	ID   int      `json:"id"`
	Name string   `json:"name"`
	Tags []string `json:"tags"`
}

// retry12ReadTracker counts Read calls on a stream body so the no-buffering
// guarantee of T-143 becomes observable.
type retry12ReadTracker struct {
	r     io.Reader
	reads atomic.Int32
}

// Read counts the call and delegates.
func (rt *retry12ReadTracker) Read(p []byte) (int, error) {
	rt.reads.Add(1)
	return rt.r.Read(p)
}

// TestRetry_BodyReplay_BytesIdentical is T-139: SetBody(struct) with three
// retries → the body bytes sent on every wire round MUST be completely
// identical (14-testing §3.2.5; the engine replays the buffered bodyBytes
// through the GetBody closure, hook spec §5.4.4).
func TestRetry_BodyReplay_BytesIdentical(t *testing.T) {
	var mu sync.Mutex
	var wireBodies [][]byte
	var hits int
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		wireBodies = append(wireBodies, b)
		hits++
		n := hits
		mu.Unlock()
		if n <= 3 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	c := newTestClient(t, srv)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(3).
		AddRetryCondition(retry12RetryOn5xx)
	t.Cleanup(retry12ReleaseIdleConns)

	payload := retry12Payload{ID: 7, Name: "resty", Tags: []string{"retry", "replay"}}
	resp, err := c.R().
		SetHeader("Content-Type", "application/json").
		SetBody(payload).
		Post("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, wireBodies, 4, "three retries → four wire rounds")
	for i, b := range wireBodies {
		assert.NotEmpty(t, b, "round %d MUST carry the encoded body", i+1)
		assert.Equal(t, wireBodies[0], b,
			"round %d body bytes MUST be completely identical to round 1", i+1)
	}
	var decoded retry12Payload
	require.NoError(t, json.Unmarshal(wireBodies[0], &decoded))
	assert.Equal(t, payload, decoded, "the replayed bytes are the encoded payload")
}

// TestRetry_BodyReplay_GetBodyClosure is T-140: with SetBody(struct) the
// engine MUST install http.Request.GetBody before HK-010 on every round
// (hook spec §5.4.4 "GetBody 设置时机"), and each GetBody() call MUST return
// a fresh Reader replaying the same bytes (14-testing §3.2.5).
func TestRetry_BodyReplay_GetBodyClosure(t *testing.T) {
	srv := newFaultServer(t, retry12Fault500)

	// probe captures the dual-GetBody check from the first HK-010 call;
	// hasGetBody records the installation per round. Both are touched from
	// hook bodies only — serial same-goroutine dispatch (hook spec §5.1.1).
	var hasGetBody []bool
	var probe struct {
		done       bool
		err1, err2 error
		b1, b2     []byte
		distinct   bool
	}
	c := newTestClient(t, srv.Server)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(1).
		AddRetryCondition(retry12RetryOn5xx).
		OnRequestBuilt(func(_ context.Context, httpReq *http.Request) error {
			hasGetBody = append(hasGetBody, httpReq.GetBody != nil)
			if httpReq.GetBody == nil || probe.done {
				return nil
			}
			probe.done = true
			gb1, err1 := httpReq.GetBody()
			gb2, err2 := httpReq.GetBody()
			probe.err1, probe.err2 = err1, err2
			probe.distinct = err1 == nil && err2 == nil && gb1 != gb2
			if err1 == nil {
				probe.b1, _ = io.ReadAll(gb1)
				_ = gb1.Close()
			}
			if err2 == nil {
				probe.b2, _ = io.ReadAll(gb2)
				_ = gb2.Close()
			}
			return nil
		})
	t.Cleanup(retry12ReleaseIdleConns)

	resp, err := c.R().
		SetHeader("Content-Type", "application/json").
		SetBody(retry12Payload{ID: 1, Name: "getbody"}).
		Post("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, 2, retry12Attempts(t, srv), "one retry → two rounds")

	assert.Equal(t, []bool{true, true}, hasGetBody,
		"the engine MUST set GetBody before HK-010 on every round (§5.4.4)")
	require.True(t, probe.done, "the probe ran on the first round")
	require.NoError(t, probe.err1)
	require.NoError(t, probe.err2)
	assert.True(t, probe.distinct, "each GetBody() call MUST return a new Reader")
	assert.NotEmpty(t, probe.b1, "the replay closure yields the encoded body")
	assert.Equal(t, probe.b1, probe.b2, "both fresh readers replay the same bytes")
}

// TestRetry_DrainAndClose_256KiB is T-141: a 300KiB response body plus a
// retry → the engine MUST NOT pull the whole body through the wire: the
// drain is capped at 256KiB (io.CopyN limit, hook spec §5.4.2/§5.4.4,
// 10-arch §4.8) on top of what the buffering step consumed (here truncated
// by SetResponseBodyLimit, T-32 semantics), and the body MUST be closed.
// The cap is made observable by an HK-007 wrapper counting the bytes read
// through the raw body plus its Close calls.
func TestRetry_DrainAndClose_256KiB(t *testing.T) {
	const respSize = 300 * 1024
	bigBody := bytes.Repeat([]byte("x"), respSize)

	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			// The write error when the client abandons the body early is
			// the expected outcome and is ignored.
			_, _ = w.Write(bigBody)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("done"))
	})

	rec := &retry12BodyRecorder{}
	c := newTestClient(t, srv)
	c.SetResponseBodyLimit(4096).
		SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(1).
		AddRetryCondition(retry12RetryOn5xx).
		WrapTransport(rec.wrapper())
	t.Cleanup(retry12ReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, "done", resp.String())

	bodies := rec.snapshot()
	require.Len(t, bodies, 2, "one tracked body per attempt")

	round1 := bodies[0]
	// The band carries a 64-byte slack over limit+cap for the buffering
	// step's truncation-detection peek (T-32 mechanics); an uncapped drain
	// would overshoot the band by tens of KiB, so the 256KiB io.CopyN
	// limit stays decisively pinned.
	assert.LessOrEqual(t, round1.reads.Load(), int64(4096+256*1024+64),
		"buffering stops at the 4KiB limit and the drain MUST NOT exceed the 256KiB io.CopyN cap")
	assert.Less(t, round1.reads.Load(), int64(respSize),
		"the drain MUST stop at the cap instead of consuming the full 300KiB body")
	assert.GreaterOrEqual(t, round1.closes.Load(), int32(1),
		"the oversized round-1 body MUST be closed before the retry (§5.4.4)")
	assert.GreaterOrEqual(t, bodies[1].closes.Load(), int32(1),
		"the final body MUST be closed as well (§5.4.2)")
}

// TestRetry_DrainAndClose_SmallBody is T-142: a 1KiB response body plus a
// retry → the body MUST be fully read and closed, and the drained connection
// MUST be reusable — proven by the second attempt arriving on the same
// client connection (identical peer address, R3 §3.3.2 / hook spec §5.4.6
// "排水与复用").
func TestRetry_DrainAndClose_SmallBody(t *testing.T) {
	smallBody := strings.Repeat("y", 1024)

	var mu sync.Mutex
	var remotes []string
	var hits int
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		remotes = append(remotes, r.RemoteAddr)
		hits++
		n := hits
		mu.Unlock()
		w.Header().Set("Content-Type", "text/plain")
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
		} else {
			w.WriteHeader(http.StatusOK)
		}
		_, _ = w.Write([]byte(smallBody))
	})

	c := newTestClient(t, srv)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(1).
		AddRetryCondition(retry12RetryOn5xx)
	t.Cleanup(retry12ReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, smallBody, resp.String(),
		"the 1KiB body MUST be completely read into the buffer")

	raw := resp.RawResponse()
	require.NotNil(t, raw)
	require.NotNil(t, raw.Body)
	buf := make([]byte, 16)
	n, readErr := raw.Body.Read(buf)
	assert.Error(t, readErr,
		"the raw body MUST already be closed after buffering (§5.4.2: 缓冲后 RawResponse().Body 已关闭)")
	assert.Zero(t, n)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, remotes, 2, "two attempts reached the server")
	assert.Equal(t, remotes[0], remotes[1],
		"the fully drained small body returned the connection to the pool: attempt 2 reuses it")
}

// TestRetry_StreamBody_NoReplay is T-143: SetBodyStream declares a
// non-replayable body — the engine MUST NOT buffer it (the reader is never
// touched) and with retryCount > 0 the execution MUST short-circuit before
// anything reaches the wire, returning ErrBodyStreamNoRetry (11-api §3.2,
// 14-testing §3.2.5, T-106 extension).
func TestRetry_StreamBody_NoReplay(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	c := newTestClient(t, srv)
	c.SetRetryCount(1)
	t.Cleanup(retry12ReleaseIdleConns)

	tracker := &retry12ReadTracker{r: bytes.NewReader([]byte("stream-payload"))}
	_, err := c.R().SetBodyStream(tracker).Post("/")
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrBodyStreamNoRetry,
		"SetBodyStream + retryCount>0 MUST fail with ErrBodyStreamNoRetry")
	assert.Zero(t, hits.Load(),
		"the short-circuit happens before execution: nothing reaches the wire")
	assert.Zero(t, tracker.reads.Load(),
		"the engine MUST NOT buffer (or otherwise read) the stream body")
}

// TestRetry_NilBody_NoEncoding is T-144: with Body==nil and a retry running,
// HK-008 MUST NOT be called at all (the encode step is skipped, T-76 rule)
// and every round's wire request MUST carry ContentLength == 0 without a
// body (14-testing §3.2.5). The counting encoder is registered for the
// request's Content-Type, so any encoding attempt would be observable.
func TestRetry_NilBody_NoEncoding(t *testing.T) {
	srv := newFaultServer(t, retry12Fault500)

	var encCalls atomic.Int32
	type wireShape struct {
		contentLength int64
		hasBody       bool
	}
	var shapes []wireShape // appended from hook bodies: serial same-goroutine dispatch
	c := newTestClient(t, srv.Server)
	c.SetEncoder("application/json", EncoderFunc(func(w io.Writer, v any) error {
		encCalls.Add(1)
		return json.NewEncoder(w).Encode(v)
	})).
		SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(1).
		AddRetryCondition(retry12RetryOn5xx).
		OnRequestBuilt(func(_ context.Context, httpReq *http.Request) error {
			shapes = append(shapes, wireShape{
				contentLength: httpReq.ContentLength,
				hasBody:       httpReq.Body != nil && httpReq.Body != http.NoBody,
			})
			return nil
		})
	t.Cleanup(retry12ReleaseIdleConns)

	resp, err := c.R().SetHeader("Content-Type", "application/json").Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, 2, retry12Attempts(t, srv), "the retry ran both rounds")

	assert.Zero(t, encCalls.Load(),
		"Body==nil → HK-008 MUST NOT be called, even with a matching Content-Type registered")
	require.Len(t, shapes, 2, "HK-010 observed both rounds")
	for i, s := range shapes {
		assert.Zero(t, s.contentLength, "attempt %d: ContentLength MUST be 0", i+1)
		assert.False(t, s.hasBody, "attempt %d: the wire request MUST carry no body", i+1)
	}
}

// TestRetry_BodyBufferPerAlloc is T-145: with SetBody(largeStruct) the
// bodyBytes buffer MUST be allocated at the first encode and MUST NOT be
// re-allocated on retries — the rounds replay the buffered bytes (14-testing
// §3.2.5, 10-arch §4.2 "bodyBytes 编码后字节（可重放）", §5.4.4; the M2-07
// loop re-runs HK-001→HK-010→RoundTrip… without re-entering HK-008). The
// counting encoder override pins it: exactly one Encode call for three wire
// rounds, and every round carries those exact bytes.
func TestRetry_BodyBufferPerAlloc(t *testing.T) {
	var mu sync.Mutex
	var wireBodies [][]byte
	var hits int
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		wireBodies = append(wireBodies, b)
		hits++
		n := hits
		mu.Unlock()
		if n <= 2 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	var encCalls atomic.Int32
	var encodedOnce []byte // written on the Do goroutine only; read after Do joins it
	c := newTestClient(t, srv)
	c.SetEncoder("application/json", EncoderFunc(func(w io.Writer, v any) error {
		encCalls.Add(1)
		var buf bytes.Buffer
		if err := json.NewEncoder(&buf).Encode(v); err != nil {
			return err
		}
		encodedOnce = buf.Bytes()
		_, err := w.Write(buf.Bytes())
		return err
	})).
		SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(2).
		AddRetryCondition(retry12RetryOn5xx)
	t.Cleanup(retry12ReleaseIdleConns)

	large := struct {
		Data string `json:"data"`
	}{Data: strings.Repeat("z", 8192)}

	resp, err := c.R().
		SetHeader("Content-Type", "application/json").
		SetBody(large).
		Post("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode())

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, wireBodies, 3, "two retries → three wire rounds")
	assert.Equal(t, int32(1), encCalls.Load(),
		"bodyBytes is allocated at the first encode and reused on retries — the encoder MUST NOT run again per round")
	assert.NotEmpty(t, encodedOnce)
	assert.Equal(t, encodedOnce, wireBodies[0], "round 1 carries the encoder output")
	assert.Equal(t, wireBodies[0], wireBodies[1], "round 2 replays the buffered bytes")
	assert.Equal(t, wireBodies[1], wireBodies[2], "round 3 replays the buffered bytes")
}

// TestRetry_HK010_BodyOverrideNoGetBody is T-146: HK-010 replaces
// httpReq.Body without syncing GetBody → the engine MUST detect the
// Body!=nil && GetBody==nil invariant violation, record it via logr.Error
// and disable the retry for this request (RetryCount treated as 0), so the
// 500 with a true HK-004 predicate still ends after a single attempt
// (hook spec §5.4.4 detection rule, §3.2.4; 14-testing §3.2.5, T-45
// extension).
func TestRetry_HK010_BodyOverrideNoGetBody(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	})

	sink := &retry12LogSink{}
	var onRetryCalls atomic.Int32
	c := newTestClient(t, srv)
	c.logger = logr.New(sink)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(2).
		AddRetryCondition(retry12RetryOn5xx).
		OnRetry(func(context.Context, *Request, *Response, error, int) {
			onRetryCalls.Add(1)
		}).
		OnRequestBuilt(func(_ context.Context, httpReq *http.Request) error {
			httpReq.Body = io.NopCloser(bytes.NewReader([]byte("override")))
			httpReq.ContentLength = int64(len("override"))
			httpReq.GetBody = nil // replaced the Body without syncing GetBody
			return nil
		})
	t.Cleanup(retry12ReleaseIdleConns)

	resp, err := c.R().
		SetHeader("Content-Type", "text/plain").
		SetBody("original").
		Post("/")
	require.NoError(t, err,
		"the disabled retry leaves the plain 500 as the final response (no errorOnNon2xx)")
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode())
	assert.Equal(t, int32(1), hits.Load(),
		"retry MUST be disabled — RetryCount treated as 0 despite the true HK-004 predicate")
	assert.Zero(t, onRetryCalls.Load(), "HK-005 never fires for a disabled retry")
	assert.GreaterOrEqual(t, sink.countErrors(), 1,
		"the invariant violation MUST be logged via logr.Error (§5.4.4 detection rule (a))")
	// P2-8 (L5 code-quality report): logr's Error contract carries a NON-NIL
	// error value — funcr renders a nil err as "<nil>" and bridged sinks may
	// reject it. The literal description travels in the constructed error.
	loggedErr := sink.firstErrorValue()
	require.NotNil(t, loggedErr, "logr.Error MUST carry a constructed non-nil error (P2-8)")
	assert.Contains(t, loggedErr.Error(), "retries disabled",
		"the error value describes the invariant violation (hook spec §5.4.4)")
	assert.Contains(t, loggedErr.Error(), "GetBody")
}

// TestResourceSafety_RetryDrainsPrevBody is T-51 (hook spec §9.1, §5.4.4/
// §5.4.6): across three retries every previous round's response body MUST
// already be closed before the next round starts — checked from HK-001,
// which runs at the top of each round after the pre-retry drain — and the
// server-side connection count MUST stay bounded because drained bodies
// return their connections to the pool.
func TestResourceSafety_RetryDrainsPrevBody(t *testing.T) {
	var mu sync.Mutex
	remoteAddrs := make(map[string]struct{})
	var hits int
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		remoteAddrs[r.RemoteAddr] = struct{}{}
		hits++
		n := hits
		mu.Unlock()
		if n <= 3 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("fault-" + strconv.Itoa(n)))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	rec := &retry12BodyRecorder{}
	var openViolations atomic.Int32
	c := newTestClient(t, srv)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(3).
		AddRetryCondition(retry12RetryOn5xx).
		WrapTransport(rec.wrapper()).
		OnBeforeRequest(func(context.Context, *Request) error {
			// HK-001 of round k runs after round k-1's pre-retry drain
			// (§5.1.2 step 13a → step 7): every tracker recorded so far
			// (rounds 1..k-1) MUST already be closed.
			for _, tr := range rec.snapshot() {
				if tr.closes.Load() == 0 {
					openViolations.Add(1)
				}
			}
			return nil
		})
	t.Cleanup(retry12ReleaseIdleConns)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode())

	mu.Lock()
	attempts := hits
	conns := len(remoteAddrs)
	mu.Unlock()
	assert.Equal(t, 4, attempts, "three retries → four attempts")

	assert.Zero(t, openViolations.Load(),
		"every previous round's body MUST be closed before the next round begins (§5.4.4 pre-retry drain invariant)")
	bodies := rec.snapshot()
	require.Len(t, bodies, 4, "one tracked body per attempt")
	for i, tr := range bodies {
		assert.GreaterOrEqual(t, tr.closes.Load(), int32(1),
			"round %d body MUST end up closed", i+1)
	}
	assert.LessOrEqual(t, conns, 2,
		"drained bodies return their connections to the pool: the server-side open connection count stays bounded")
}
