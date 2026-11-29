package resty

// Performance benchmarks, M1 scope only (14-testing §5.1/§5.2, 12-perf §5):
//
//	B1  BenchmarkNoHooks_Get           bare GET, no Hook, no SetResult   allocs ≤ 8  (redline > 12)
//	B2  BenchmarkNoHooks_PostJSON      POST + JSON body encode, no Hook  allocs ≤ 15 (redline > 20)
//	B5  BenchmarkWithCodec_JSON_Decode POST + SetResult + JSON decode    allocs ≤ 16 (redline > 22)
//	B10 BenchmarkRequestBuilder_Chain  10 chained setters, tracking only (no redline)
//	    BenchmarkStdlibBaseline_Get    bare net/http control on the same httptest server
//
// BenchmarkStdlibBaseline_Get is the M2 control baseline for
// BenchmarkNoHooks_Overhead (12-perf §5.1: allocs delta MUST == 0). D-21:
// resty's zero-config path performs no context injection, so the bare
// http.Client comparison is apples-to-apples.
//
// Measurement rules (14-testing §5.2): httptest.NewServer only (local
// loopback, zero network jitter); 10 warm-up iterations before
// b.ResetTimer(); b.ReportAllocs() always; -benchtime/-count are supplied
// externally (SHOULD -benchtime=2s -count=10 for official runs). Benchmarks
// MUST NOT run under -race (14-testing §2.5: race runs cover tests only).
//
// M2-15: hook/retry benchmarks land here (B3/B4/B6~B9)

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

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

// benchNewServer starts an httptest server closed via b.Cleanup. Cleanup
// order is LIFO, so callers register releaseDefaultIdleConns AFTER this to
// drop pooled keep-alive connections before the server closes (keeps the
// package-wide goleak guard in leak_test.go green under -bench).
func benchNewServer(b *testing.B, h http.HandlerFunc) *httptest.Server {
	b.Helper()
	srv := httptest.NewServer(h)
	b.Cleanup(srv.Close)
	return srv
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
	srv := benchNewServer(b, benchJSONHandler())
	b.Cleanup(releaseDefaultIdleConns)

	client := New().SetBaseURL(srv.URL)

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
	srv := benchNewServer(b, benchJSONHandler())
	b.Cleanup(releaseDefaultIdleConns)

	client := New().SetBaseURL(srv.URL)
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
	srv := benchNewServer(b, benchJSONHandler())
	b.Cleanup(releaseDefaultIdleConns)

	client := New().SetBaseURL(srv.URL)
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
// setters on a fresh Request, builder cost only — nothing is executed, so no
// server or connection warm-up is involved beyond a discardable warm-up
// loop. CI tracks the allocs/op trend (14-testing §5.1 auxiliary table).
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
	defer resp.Body.Close()
	_, err = io.ReadAll(resp.Body)
	return err
}

// BenchmarkStdlibBaseline_Get is the bare net/http control baseline: a
// zero-value http.Client (same http.DefaultTransport as a zero-config New())
// issuing the equivalent GET against the same httptest server as B1. It
// exists so M2's BenchmarkNoHooks_Overhead can assert allocs delta == 0
// (12-perf §5.1); no allocs redline applies to the baseline itself.
func BenchmarkStdlibBaseline_Get(b *testing.B) {
	srv := benchNewServer(b, benchJSONHandler())
	b.Cleanup(releaseDefaultIdleConns)

	httpClient := &http.Client{}
	url := srv.URL + "/ping"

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
