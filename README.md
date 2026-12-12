# resty

[![DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/shengyanli1982/resty)

A minimal, resource-safe HTTP client for Go — the unified HTTP layer for the shengyanli1982 ecosystem.

resty wraps `net/http` with a chainable API, engine-managed resource cleanup, retries with replayable bodies, and eleven typed extension points. It never pools `Request`/`Response` objects, never decodes silently, and charges zero dispatch overhead when you register no hooks. The only runtime dependency of the core package is [logr](https://github.com/go-logr/logr).

## Features

- **Resource-safe by design** — the engine buffers and closes every response body at a single defer point (a ≤256 KiB drain covers any unread remainder, e.g. after `SetResponseBodyLimit` truncation or a mid-read failure) on success, error, panic, and cancellation paths alike; retries drain the previous body before the next attempt so connections stay reusable. `Client.Close()` releases idle connections and their goroutines (verified with goleak).
- **Zero hooks, zero overhead** — hook dispatch takes a literal `len(hooks) == 0` fast path: no closures, no defers, no allocations when nothing is registered. What you don't use, you don't pay for.
- **11 hook extension points** — typed hooks HK-001…HK-011 (before-request, after-response, error, retry condition, on-retry, panic, transport wrapping, request encoder, response decoder, raw-request, after-decode). Each is a small typed surface — function types for the nine hooks, the `Encoder`/`Decoder` interfaces for the two codec points — registered at construction time and read-only at runtime; no big-interface boilerplate.
- **Codec registry** — JSON is built in; any other Content-Type is served by `Encoder`/`Decoder` registries with strict MIME routing. There is no silent fallback: an unmatched Content-Type short-circuits with a `*CodecError` instead of pretending to decode.
- **Retries & backoff** — retry conditions (OR semantics), built-in fixed / exponential / jitter backoff, `Retry-After` honored whenever the server sends it, replayable request bodies, pre-retry body drain, and a three-layer timeout budget (total / per-attempt / backoff cap).
- **TraceInfo** — opt-in `net/http/httptrace` phase timing (DNS / TCP / TLS / server / TTFB / total) returned as an immutable value snapshot; zero allocation when disabled.
- **Prometheus & ecosystem** — a zero-dependency `MetricsRecorder` interface in core, a Prometheus adapter in the separate `contrib/restyprom` module, and first-class integration patterns for [gs](https://github.com/shengyanli1982/gs) (graceful shutdown) and [karta](https://github.com/shengyanli1982/karta) (batch concurrency).

## Install

```sh
go get github.com/shengyanli1982/resty
```

Requires **Go 1.25+**. The Prometheus adapter is a separate module, so you never download `prometheus/client_golang` unless you ask for it:

```sh
go get github.com/shengyanli1982/resty/contrib/restyprom
```

## Quick start

Adapted from the GoDoc example `ExampleClient_R` / `ExampleRequest_SetResult`:

```go
package main

import (
	"fmt"
	"log"

	"github.com/shengyanli1982/resty"
)

func main() {
	client := resty.New().SetBaseURL("https://api.example.com")
	defer client.Close() // releases idle connections and their goroutines

	type User struct {
		ID   int    `json:"id"`
		Name string `json:"name"`
	}

	// GET + auto-decode: SetResult injects the value the JSON decoder fills.
	var user User
	resp, err := client.R().
		SetResult(&user).
		Get("/users/7")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("status:", resp.StatusCode())
	fmt.Println("user:", user.ID, user.Name)

	// POST + JSON body: SetBody encodes the map via the registered
	// "application/json" encoder.
	var created User
	resp, err = client.R().
		SetHeader("Content-Type", "application/json").
		SetBody(map[string]any{"name": "Alice"}).
		SetResult(&created).
		Post("/users")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("created:", created.ID, created.Name)
}
```

By default the engine buffers the whole response body and closes it for you — on every path, including errors and panics. **The streaming escape hatches transfer that responsibility to you; see [Resource ownership](#resource-ownership) before using them.**

## Core usage

### Hooks: `OnBeforeRequest` (HK-001) and `WrapTransport` (HK-007)

`OnBeforeRequest` runs before every request attempt — including each retry — so hook mutations must be idempotent. Returning a non-nil error short-circuits the request and triggers the `OnError` hook (HK-003).

```go
client := resty.New().
	SetBaseURL("https://api.example.com").
	OnBeforeRequest(func(ctx context.Context, req *resty.Request) error {
		req.SetHeader("X-Tenant-ID", "acme")
		return nil
	})
defer client.Close()

resp, err := client.R().Get("/profile")
```

`WrapTransport` decorates the transport the engine builds: each registered wrapper becomes one onion layer at the wire level, below every resty middleware and hook. This is the grafting point for `otelhttp`, `httpmock`, circuit breakers, and similar `http.RoundTripper` ecosystems. The first-registered wrapper is the outermost layer. Per the `RoundTripper` contract, clone the request before modifying it — never mutate in place.

```go
// traceTransport stamps a fixed tracing header onto every wire request.
type traceTransport struct {
	next http.RoundTripper
}

func (t traceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	wire := req.Clone(req.Context())
	wire.Header.Set("X-Trace-Mode", "on")
	return t.next.RoundTrip(wire)
}

client := resty.New().
	SetBaseURL("https://api.example.com").
	WrapTransport(func(rt http.RoundTripper) http.RoundTripper {
		return traceTransport{next: rt}
	})
defer client.Close()
```

Hook registration is construction-phase only: after the first request freezes the chain, further `WrapTransport` registration has no effect — derive a new client with `Clone()` instead.

The full set of eleven extension points: `OnBeforeRequest` (HK-001), `OnAfterResponse` (HK-002), `OnError` (HK-003), `AddRetryCondition` (HK-004), `OnRetry` (HK-005), `OnPanic` (HK-006), `WrapTransport` (HK-007), `SetEncoder` (HK-008), `SetDecoder` (HK-009), `OnRequestBuilt` (HK-010), `OnAfterDecode` (HK-011). All can be registered at client level; the request-scoped hooks additionally accept per-request registration. `Hooks()` returns a read-only snapshot of what is registered.

### Custom codecs: `SetDecoder`

JSON is the only built-in codec. Register a decoder for any other response Content-Type; the engine routes the response body to the decoder registered for its media type (strict `mime.ParseMediaType` matching, no substring guesses):

```go
client := resty.New().
	SetBaseURL("https://api.example.com").
	SetDecoder("application/xml", resty.DecoderFunc(func(r io.Reader, v any) error {
		return xml.NewDecoder(r).Decode(v)
	}))
defer client.Close()

type Feed struct {
	Title   string `xml:"title"`
	Entries int    `xml:"entries"`
}
var feed Feed

resp, err := client.R().
	SetHeader("Accept", "application/xml").
	SetResult(&feed).
	Get("/feed.xml")
```

If the response Content-Type has no registered decoder, the request fails fast with a `*CodecError` — resty never silently skips a decode you asked for. `SetEncoder` is the symmetric registration for request bodies.

### Retries & backoff

`SetRetryCount(3)` grants up to three retries (four attempts in total). Conditions registered via `AddRetryCondition` (HK-004) are OR-combined with short-circuit evaluation; attempts are 1-based; `OnRetry` (HK-005) observes each retry after the backoff wait completes, just before the next attempt.

```go
client := resty.New().
	SetBaseURL("https://api.example.com").
	SetRetryCount(3).
	SetBackoffFunc(resty.FixedBackoff(time.Millisecond)).
	AddRetryCondition(func(ctx context.Context, req *resty.Request, resp *resty.Response, err error) bool {
		return err != nil || resp.StatusCode() >= 500
	})
defer client.Close()

resp, err := client.R().Get("/flaky")
```

Backoff options:

- Built-in strategies: `resty.FixedBackoff(interval)`, `resty.ExponentialBackoff(base, max)`, `resty.JitterBackoff(base, max, ratio)`; or inject any `BackoffFunc` via `SetBackoffFunc`. Default waits are configured with `SetRetryWaitTime` / `SetRetryMaxWaitTime`.
- A server-provided `Retry-After` header (seconds or HTTP-date, honored on any response status) takes precedence as `max(retryAfter, backoff)`, capped by the retry timeout.
- The timeout budget has three layers: `SetTotalTimeout` wraps the whole logical request including all retries; `SetTimeout` bounds each attempt with a fresh child context; `SetRetryTimeout` caps a single backoff wait.
- Retries are safe by construction: the previous response body is drained (256 KiB cap, aligned with stdlib) and closed before the next attempt, and request bodies are made replayable — a structured body is encoded once into an in-memory buffer and every attempt replays byte-identical bytes through `GetBody` (see [Resource ownership](#resource-ownership) for the `SetBodyStream` escape hatch).
- `SetRetryConditionExhaustive(true)` switches condition evaluation from OR short-circuit to exhaustive (all conditions run, for audit scenarios).

### TraceInfo

Per-request phase timing is opt-in and costs zero allocation while disabled. `TraceInfo` is an immutable value snapshot; on retried requests it reflects the final attempt.

```go
resp, err := client.R().
	EnableTraceInfo().
	Get("/users/7")
if err != nil {
	log.Fatal(err)
}

ti := resp.TraceInfo()
fmt.Println(ti.DNSLookup, ti.TCPConnect, ti.TLSHandshake)
fmt.Println(ti.Server, ti.TTFB, ti.Total)
fmt.Println(ti.Attempt, ti.Reused, ti.WasIdle, ti.IdleTime, ti.RemoteAddr)
```

### Prometheus metrics (restyprom)

The core package defines only the `MetricsRecorder` interface; the Prometheus implementation lives in the `contrib/restyprom` module. Inject a recorder and every request is measured automatically:

```go
import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/shengyanli1982/resty"
	"github.com/shengyanli1982/resty/contrib/restyprom"
)

registry := prometheus.NewRegistry() // inject your own Registerer, not the DefaultRegisterer

recorder := restyprom.NewRecorder(registry,
	restyprom.WithNamespace("myapp"),
	restyprom.WithConstLabels(prometheus.Labels{"service": "user-svc"}),
)

client := resty.New().
	SetBaseURL("https://api.example.com").
	SetMetricsRecorder(recorder)
defer client.Close()
```

With the default namespace `resty` and subsystem `http_client`, the recorder registers:

| Metric | Type | Labels |
|--------|------|--------|
| `resty_http_client_requests_total` | CounterVec | method, host, status_code |
| `resty_http_client_request_duration_seconds` | HistogramVec | method, host, status_code |
| `resty_http_client_retries_total` | CounterVec | method, host |
| `resty_http_client_active_requests` | GaugeVec | method, host |

Registration is fault-tolerant (`registerOrReuse`): multiple recorders can share one registry and their series aggregate instead of panicking on duplicates. A nil recorder costs nothing — the metric path is skipped with a single nil check.

### Ecosystem integration

#### gs — graceful shutdown

`Client.Close()` is idempotent and matches the `func()` cancel-handle signature of [gs](https://github.com/shengyanli1982/gs) directly. gs cancels the stop context first (aborting in-flight requests), then runs the registered handles (releasing idle connections):

```go
import (
	"fmt"

	"github.com/shengyanli1982/gs"
	"github.com/shengyanli1982/resty"
)

sig := gs.NewTerminateSignal()
stopCtx := sig.GetStopContext()

client := resty.New().
	SetBaseURL("https://api.example.com").
	SetRetryCount(2)

// On SIGTERM/SIGINT, gs closes the client's idle connections.
sig.RegisterCancelHandles(client.Close)

go func() {
	resp, err := client.R().
		SetContext(stopCtx). // in-flight requests abort when shutdown starts
		Get("/long-polling")
	if err != nil {
		fmt.Println("request aborted by shutdown:", err)
		return
	}
	fmt.Println("response:", resp.StatusCode())
}()

gs.WaitForSync(sig) // block until signaled; then all cancel handles run
```

Requests issued after `Close()` fail fast with `resty.ErrClientClosed` without touching the network. Keep resty's `SetTotalTimeout` below your shutdown budget so requests time out before the process is force-killed.

#### karta — concurrent batch calls

One shared, construction-time-configured client serves all [karta](https://github.com/shengyanli1982/karta) workers; the worker context propagates into every request via `SetContext`, so task cancellation and timeouts cascade automatically:

```go
import (
	"context"
	"fmt"
	"time"

	"github.com/shengyanli1982/karta/v2"
	"github.com/shengyanli1982/resty"
)

type FetchInput struct {
	ID   int
	Path string
}

type FetchOutput struct {
	StatusCode int
	Body       string
}

client := resty.New().
	SetBaseURL("https://api.example.com").
	SetTimeout(5 * time.Second).
	SetRetryCount(2)
defer client.Close()

handler := func(ctx context.Context, in FetchInput) (FetchOutput, error) {
	resp, err := client.R().
		SetContext(ctx). // propagate the karta worker context
		Get(in.Path)
	if err != nil {
		return FetchOutput{}, fmt.Errorf("fetch %d: %w", in.ID, err)
	}
	return FetchOutput{StatusCode: resp.StatusCode(), Body: resp.String()}, nil
}

group := karta.NewGroup(handler, karta.WithGroupWorkers(4))

inputs := []FetchInput{
	{ID: 1, Path: "/users/1"},
	{ID: 2, Path: "/users/2"},
}

results := group.Map(context.Background(), inputs)
for _, r := range results {
	if !r.Ok() {
		fmt.Println("task failed:", r.Err)
		continue
	}
	fmt.Println("status:", r.Value.StatusCode)
}
```

The two retry layers stay separated: resty retries at the HTTP level (inside one handler invocation), while karta middleware retries at the task level (re-scheduling the handler). Keep the product of both budgets reasonable.

## Performance

Official comparison run against bare stdlib, go-resty v3, and req v3 — identical out-of-process `httptest` server over loopback TCP, identical handler, full `http.Transport` path with keep-alive reuse, no mock transports, no feature disabled on any client to beautify numbers.

Simple GET (`GET /ping` + full response body read):

| Client | ns/op | B/op | allocs/op |
|--------|-------:|------:|----------:|
| bare stdlib (`net/http`) | 32.72µs | 4.025KiB | 50 |
| **resty (this repo)** | **32.54µs** | **4.827KiB** | **53** |
| go-resty v3.0.0-rc.4 (`resty.dev/v3`) | 35.07µs | 6.331KiB | 72 |
| req v3.61.0 (`github.com/imroc/req/v3`) | 40.26µs | 11.41KiB | 99 |

POST + JSON encode:

| Client | ns/op | B/op | allocs/op |
|--------|-------:|------:|----------:|
| bare stdlib (`net/http`) | 35.52µs | 5.521KiB | 63 |
| **resty (this repo)** | **35.23µs** | **6.897KiB** | **66** |
| go-resty v3.0.0-rc.4 (`resty.dev/v3`) | 37.85µs | 7.166KiB | 80 |
| req v3.61.0 (`github.com/imroc/req/v3`) | 44.55µs | 13.90KiB | 118 |

Highlights (benchstat, n=10 per benchmark, `-benchmem -count=10 -benchtime=2s`):

- Simple-GET allocs/op: **−26.4% vs go-resty v3** (72 → 53) and **−46.5% vs req v3** (99 → 53); POST+JSON: **−17.5% vs go-resty v3** (80 → 66) and **−44.1% vs req v3** (118 → 66). Every allocs/op value is deterministic — identical across all 10 runs of every benchmark — and resty also wins ns/op and B/op on both scenarios against both competitors.
- Overhead over bare stdlib is +3 allocs/op on GET (the `*Request`/`*Response` envelopes and the joined URL string) and +3 on POST: the JSON encode path adds the same +13 allocs/op for resty as for a hand-rolled `json.Marshal` + `http.Post`. With zero hooks registered, hook dispatch itself costs literally zero.
- Measurement environment: Windows 10 amd64, Go 1.26.11, Intel Core i5-12400F (GOMAXPROCS=12). Absolute-value caveat: the bare-stdlib baseline on this Windows + Go 1.26 machine (50 allocs on GET) sits far above older Linux-based research estimates; all four clients share this inflated platform baseline, so the relative conclusions are unaffected.
- Reproduction harness: `integration/bench` (build tag `bench_compare`), run from the `integration` module with `go test -tags bench_compare -run='^$' -bench=. -benchmem -count=10 -benchtime=2s ./bench` and analyzed with `benchstat`.

## Resource ownership

> **Warning — three APIs transfer resource responsibility from the engine to you.** By default resty buffers the response body and closes it at a single defer point on every exit path (success, error, panic, cancellation). The escape hatches below deliberately opt out of that contract:

| API | What transfers to you | What you must do |
|-----|----------------------|------------------|
| `Request.SetDoNotParseResponse(true)` | The engine no longer buffers or closes the response body. | You own `resp.RawBody()` (an `io.ReadCloser`): drain and close it yourself, or the connection (and its goroutines) leaks. |
| `Request.SetBodyStream(reader)` | The body is streamed as-is and is **not replayable**. | Retries are disabled for this request: with a positive retry count, execution short-circuits with `resty.ErrBodyStreamNoRetry` rather than silently resending an empty body. |
| `OnRequestBuilt` (HK-010, client or request level) | You receive the final `*http.Request` before it hits the wire. | Mutating headers is safe. If you replace `Body`, you own its `ReadCloser` lifecycle and must keep `GetBody` in sync — replacing `Body` without `GetBody` makes the engine log an error and disable retries for that request. |

Two related facts worth knowing:

- A structured request body (struct/map/form) **is fully buffered in memory** when the engine encodes it — retries or not — and `GetBody` replays those bytes on every attempt; `SetBodyStream` and multipart bodies are the non-buffered escape hatches for large or one-shot payloads.
- `Client.Close()` is idempotent, never force-aborts in-flight requests (that is the context's job), and post-`Close` requests fail fast with `resty.ErrClientClosed`.

## Optimization tips

User-side recommendations from the performance & resource-safety specification:

1. **Raise `MaxIdleConnsPerHost` to match your concurrency (50–100).** The stdlib default is 2, which starves microservice traffic and causes frequent re-dials plus TCP TIME_WAIT buildup. Install a tuned transport:

   ```go
   tr := http.DefaultTransport.(*http.Transport).Clone()
   tr.MaxIdleConnsPerHost = 100

   client := resty.New().SetTransport(tr)
   ```

2. **Reuse one `*Client` instance; never construct per request.** Construction allocates codec maps, and the first request builds the transport chain; the connection pool only pays off across requests.
3. **On no-body GET requests, avoid setters beyond `SetHeader`.** Header/query/cookie/body maps are lazily initialized — every setter you skip is an allocation you never make.
4. **Stream large downloads with `SetDoNotParseResponse(true)`.** Avoids buffering O(body) memory — and remember you own the close (see [Resource ownership](#resource-ownership)).
5. **Set `GOMEMLIMIT` in production (Go 1.19+).** The soft memory limit makes the GC pace itself up as you approach the ceiling instead of OOMing.
6. **Process-wide GC knobs are the host's privilege.** resty never calls `debug.SetGCPercent` or `debug.SetMemoryLimit` — your application owns those decisions, and the library will not override them.
7. **At high QPS, derive per-caller clients with `Client.Clone()`.** A clone gets its own `*http.Client` while sharing the parent's underlying `*http.Transport` — one connection pool — and keeps hook/codec configuration fully independent. Open/closed state is separate too, but note that either client's `Close()` sweeps the shared pool's idle connections; the survivor transparently re-dials on its next request.

## Versioning

resty adheres to [Semantic Versioning 2.0.0](https://semver.org/spec/v2.0.0.html):

| Commitment | Rule |
|-----------|------|
| MAJOR | Breaking API changes. Modifying an existing signature requires a migration guide and at least one MINOR of deprecation lead time. |
| MINOR | Backward-compatible additions: new APIs and new hook points. |
| PATCH | Bug fixes. |
| Hook cap | Extension points are capped at **11** (HK-001…HK-011 — the cap is reached). A new hook point can only arrive in a MINOR after re-review; cross-cutting configuration goes through setter injection points instead of new hooks. |
| Deprecation | Deprecated APIs get a `// Deprecated:` comment, remain for at least one MINOR cycle, and document their replacement. |
| Compatibility | Semantics of released APIs never change in MINOR/PATCH releases; new fields always have working zero-value defaults. |
| Go version | Minimum supported version is **Go 1.25**. Raising the minimum Go version is a MAJOR change. |

## License

[MIT](LICENSE)
