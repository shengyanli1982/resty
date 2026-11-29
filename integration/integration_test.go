// Package integration hosts ecosystem integration tests for the resty client
// against the shengyanli1982 ecosystem libraries (karta/v2, gs, vowlink).
//
// This directory is a nested Go module (see go.mod) so that the core resty
// module keeps zero ecosystem dependencies (D-16 / OQ-01). All tests run
// fully offline against net/http/httptest loopback servers (TP4 policy).
//
// Scenarios (15-integration-ecosystem.md §8.1, scoped by runbook §7.1 M4-03):
//   - karta:   Group.Map handler issuing resty calls (ctx propagation + concurrency).
//   - vowlink: Promise wrapping a synchronous resty call (resolve/reject).
//   - gs:      graceful shutdown end-to-end (stopCtx cascade + RegisterCancelHandles(client.Close)).
//
// The retry semantic-alignment scenario (15-eco §8.1 rows 1-2) belongs to
// retry_align_test.go (M4-04) and is intentionally not covered here.
//
// API drift note (roadmap R6): ecosystem library APIs are asserted against the
// module-cache sources of the pinned versions (karta/v2 v2.0.5, gs v0.1.8,
// vowlink v0.1.10), which differ from the 15-eco design examples in three
// places: vowlink executors take resolve/reject of type func(any, error);
// karta Result exposes Value/Err/Ok()/Unwrap(); gs exposes Close/SyncClose
// methods plus package-level WaitFor* signal helpers.
package integration

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/shengyanli1982/gs"
	"github.com/shengyanli1982/karta/v2"
	"github.com/shengyanli1982/resty"
	"github.com/shengyanli1982/vowlink"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// kartaWorkers is the karta Group worker count used by the Map scenarios.
const kartaWorkers = 8

// kartaInputCount exceeds karta's internal seqThreshold (128, group.go) so
// that Group.Map takes the concurrent worker path instead of the sequential
// fast path; otherwise no cross-goroutine client sharing would be exercised.
const kartaInputCount = 256

// signalTimeout bounds waits on in-flight request signals so that a broken
// scenario fails fast instead of hanging until the go test global timeout.
const signalTimeout = 15 * time.Second

// fetchInput is the karta task input: one loopback GET per item.
type fetchInput struct {
	ID   int
	Path string
}

// fetchOutput is the karta task output extracted from the resty response.
type fetchOutput struct {
	StatusCode int
	Body       string
}

// newEchoServer starts a loopback server that replies 200 with the request
// path as the plain-text body, letting tests assert index alignment between
// karta inputs and results.
func newEchoServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte(r.URL.Path))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// newBlockingServer starts a loopback server whose handler blocks until the
// request context is done, simulating a long-polling endpoint. Each parked
// request signals started (buffered, non-blocking send) so tests can wait
// until requests are in flight before cancelling.
func newBlockingServer(t *testing.T, started chan<- struct{}) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default: // Buffer full: never block the handler on signal delivery.
		}
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	return srv
}

// waitSignals receives n values from ch, failing the test on timeout.
func waitSignals(t *testing.T, ch <-chan struct{}, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-ch:
		case <-time.After(signalTimeout):
			t.Fatalf("timed out waiting for in-flight request signal %d/%d", i+1, n)
		}
	}
}

// newFetchHandler builds a karta handler that issues one resty GET per task,
// propagating the karta worker context into the request. The resty client is
// shared by all workers (construction-time configuration, runtime read-only).
func newFetchHandler(client *resty.Client) karta.Handler[fetchInput, fetchOutput] {
	return func(ctx context.Context, in fetchInput) (fetchOutput, error) {
		resp, err := client.R().
			SetContext(ctx). // Propagate the karta worker context into resty.
			SetHeader("Accept", "text/plain").
			Get(in.Path)
		if err != nil {
			return fetchOutput{}, fmt.Errorf("fetch %d: %w", in.ID, err)
		}
		return fetchOutput{StatusCode: resp.StatusCode(), Body: resp.String()}, nil
	}
}

// newFetchInputs builds n loopback task inputs with distinct paths.
func newFetchInputs(n int) []fetchInput {
	jobs := make([]fetchInput, n)
	for i := range jobs {
		jobs[i] = fetchInput{ID: i, Path: fmt.Sprintf("/items/%d", i)}
	}
	return jobs
}

// TestIntegrationKartaGroupMap covers 15-eco §8.1: "Handler 内 resty 调用:
// karta Group.Map + resty Client，验证 ctx 传播与并发安全".
func TestIntegrationKartaGroupMap(t *testing.T) {
	t.Run("concurrent map over a shared client", func(t *testing.T) {
		srv := newEchoServer(t)
		client := resty.New().
			SetBaseURL(srv.URL).
			SetTimeout(10 * time.Second)
		defer client.Close()

		group := karta.NewGroup(newFetchHandler(client), karta.WithGroupWorkers(kartaWorkers))
		jobs := newFetchInputs(kartaInputCount)

		results := group.Map(context.Background(), jobs)

		require.Len(t, results, len(jobs))
		for i, r := range results {
			require.True(t, r.Ok(), "task %d failed: %v", i, r.Err)
			assert.Equal(t, http.StatusOK, r.Value.StatusCode, "task %d", i)
			// Index-aligned results prove the shared client served concurrent
			// workers without cross-talk; -race covers the safety itself.
			assert.Equal(t, jobs[i].Path, r.Value.Body, "task %d body must match its input", i)
		}
	})

	t.Run("context cancellation propagates into resty calls", func(t *testing.T) {
		started := make(chan struct{}, 2*kartaWorkers)
		srv := newBlockingServer(t, started)
		client := resty.New().
			SetBaseURL(srv.URL).
			SetTimeout(30 * time.Second)
		defer client.Close()

		group := karta.NewGroup(newFetchHandler(client), karta.WithGroupWorkers(kartaWorkers))
		jobs := newFetchInputs(kartaInputCount)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		mapDone := make(chan []karta.Result[fetchOutput], 1)
		go func() {
			mapDone <- group.Map(ctx, jobs)
		}()

		// Every worker (caller-as-worker included) is now parked on a blocking
		// request. Cancel cascades: external ctx -> karta merged worker ctx
		// (context.AfterFunc) -> resty request ctx -> server request ctx.
		waitSignals(t, started, kartaWorkers)
		cancel()

		var results []karta.Result[fetchOutput]
		select {
		case results = <-mapDone:
		case <-time.After(signalTimeout):
			t.Fatal("karta Group.Map did not return after context cancellation")
		}

		require.Len(t, results, len(jobs))
		for i, r := range results {
			// In-flight tasks fail through resty with a wrapped cancellation;
			// tasks never started are filled with the worker ctx error by
			// karta itself. Both chain to context.Canceled.
			require.Error(t, r.Err, "task %d must fail after cancellation", i)
			assert.ErrorIs(t, r.Err, context.Canceled, "task %d error must chain to context.Canceled", i)
		}
	})
}

// TestIntegrationVowlinkPromise covers 15-eco §8.1: "Promise 包裹 resty:
// executor 内同步调用，验证 resolve/reject 正确性".
func TestIntegrationVowlinkPromise(t *testing.T) {
	srv := newEchoServer(t)
	client := resty.New().
		SetBaseURL(srv.URL).
		SetTimeout(10 * time.Second)
	defer client.Close()

	t.Run("resolve on success", func(t *testing.T) {
		// vowlink v0.1.10 runs the executor synchronously inside NewPromise,
		// so the promise is already settled when the constructor returns.
		p := vowlink.NewPromise(func(resolve func(any, error), reject func(any, error)) {
			resp, err := client.R().
				SetContext(context.Background()). // vowlink carries no ctx; use Background.
				Get("/users/1")
			if err != nil {
				reject(nil, err)
				return
			}
			resolve(resp.String(), nil)
		})

		require.NoError(t, p.GetReason())
		assert.Equal(t, "/users/1", p.GetValue())

		// A chained transformation stays on the fulfilled path.
		upper := p.Then(func(v any) (any, error) {
			return strings.ToUpper(v.(string)), nil
		}, nil)
		require.NoError(t, upper.GetReason())
		assert.Equal(t, "/USERS/1", upper.GetValue())
	})

	t.Run("reject on transport failure", func(t *testing.T) {
		// A server closed before use yields connection-refused errors, which
		// resty surfaces as a transport error and the executor maps to reject.
		dead := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		deadURL := dead.URL
		dead.Close()

		deadClient := resty.New().
			SetBaseURL(deadURL).
			SetTimeout(5 * time.Second)
		defer deadClient.Close()

		p := vowlink.NewPromise(func(resolve func(any, error), reject func(any, error)) {
			resp, err := deadClient.R().
				SetContext(context.Background()).
				Get("/users/1")
			if err != nil {
				reject(nil, err)
				return
			}
			resolve(resp.String(), nil)
		})

		require.Error(t, p.GetReason())
		assert.Nil(t, p.GetValue())

		// Catch observes the rejection reason and recovers the chain with a
		// fallback value (15-eco §6.1 bridging pattern).
		var caught error
		recovered := p.Catch(func(err error) (any, error) {
			caught = err
			return "fallback", nil
		})
		assert.Equal(t, p.GetReason(), caught)
		require.NoError(t, recovered.GetReason())
		assert.Equal(t, "fallback", recovered.GetValue())
	})
}

// TestIntegrationGsGracefulShutdown covers 15-eco §8.1 "全生态" row:
// "gs 关停 + resty ctx 级联取消" end-to-end, i.e. stopCtx cascade aborts the
// in-flight request and RegisterCancelHandles(client.Close) closes the client.
func TestIntegrationGsGracefulShutdown(t *testing.T) {
	started := make(chan struct{}, 4)
	srv := newBlockingServer(t, started)

	// gs.TerminateSignal owns the shutdown sequence: cancel stopCtx first,
	// then run the registered cancel handles (15-eco §4.2 ordering).
	sig := gs.NewTerminateSignal()
	stopCtx := sig.GetStopContext()

	client := resty.New().
		SetBaseURL(srv.URL).
		SetTimeout(30 * time.Second)

	// RegisterCancelHandles is variadic over func(); client.Close matches the
	// signature directly and releases idle connections on shutdown.
	sig.RegisterCancelHandles(client.Close)

	reqErr := make(chan error, 1)
	go func() {
		resp, err := client.R().
			SetContext(stopCtx). // stopCtx cascade: gs cancel -> request abort.
			Get("/long-polling")
		if err != nil {
			reqErr <- err
			return
		}
		reqErr <- fmt.Errorf("unexpected response %d", resp.StatusCode())
	}()

	// Wait until the request is parked on the server, then trigger shutdown.
	// SyncClose replaces the OS-signal-driven gs.WaitForSync flow (which
	// blocks on SIGINT/SIGTERM and is not deterministically triggerable in
	// tests) with a programmatic call into the same shutdown path: cancel
	// stopCtx, run handles synchronously, return once all are done.
	waitSignals(t, started, 1)
	sig.SyncClose(nil)

	select {
	case err := <-reqErr:
		assert.ErrorIs(t, err, context.Canceled, "in-flight request must abort via stopCtx")
	case <-time.After(signalTimeout):
		t.Fatal("in-flight request did not abort after gs shutdown")
	}

	assert.ErrorIs(t, stopCtx.Err(), context.Canceled)

	// SyncClose has returned, so the registered handle must have closed the
	// client: subsequent requests fail fast with resty.ErrClientClosed.
	_, err := client.R().Get("/after-shutdown")
	assert.ErrorIs(t, err, resty.ErrClientClosed)
}
