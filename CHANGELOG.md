# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.0.0] - 2026-11-30

Initial release: a minimal, resource-safe HTTP client for Go and the unified
HTTP layer for the shengyanli1982 ecosystem. The core package has exactly one
runtime dependency (`github.com/go-logr/logr`) beyond the standard library; the
Prometheus adapter ships as the separate `restycontrib/restyprom` module.

The v1 scope follows the feature convergence report (`04-feature-convergence`):
**28 IN** features implemented, a **10-item OUT** boundary, and **8 v2 MAYBE**
deferrals, each with a registered re-evaluation trigger.

### Added

Core request domain (F01–F09):

1. Chainable API — `Client.R()` builds a `*Request`; setters chain; `Get` / `Post` / `Put` / `Patch` / `Delete` / `Head` / `Options` / `Execute` dispatch. (F01)
2. `SetBaseURL` with path joining; absolute request URLs bypass the base URL. (F02)
3. Header / query / path parameter setters — `SetHeader`, `SetQueryParam`, `SetPathParam` with `{name}` template substitution. (F03)
4. Request bodies — `SetBody` (auto-encoded via the Content-Type's registered encoder), `SetJSONBody`, `SetFormData`, and `[]byte` / `string` / `io.Reader` pass-through. (F04)
5. `SetBodyStream` — explicit non-replayable stream declaration; retries are disabled for such requests (`ErrBodyStreamNoRetry` instead of a silently empty resend). (F05)
6. `SetResult(&v)` response auto-decode, routed by response Content-Type; no silent fallback — an unmatched decoder short-circuits with `*CodecError`. (F06)
7. Raw response access — `Body()` / `Bytes()` / `String()`, `StatusCode()` / `Status()` / `Proto()` / `Header()`, `IsSuccess()` / `IsError()`, `RawResponse()`, `Truncated()`. (F07)
8. `SetDoNotParseResponse(true)` streaming escape hatch — body buffering and closing transfer to the caller (`RawBody()`). (F08)
9. Context propagation via `Request.SetContext(ctx)` (per the API-design ruling), plus context helpers `RequestIDFromContext` / `AttemptFromContext` / `StartedAtFromContext` / `ClientNameFromContext` / `LoggerFromContext`. (F09)

Reliability domain (F10–F15):

10. Retry engine — `SetRetryCount` + `AddRetryCondition` (HK-004, OR semantics with short-circuit), 1-based attempts, full hook chain re-run per attempt. (F10)
11. Backoff strategies — built-in `FixedBackoff` / `ExponentialBackoff` / `JitterBackoff`, custom `SetBackoffFunc` injection, `SetRetryWaitTime` / `SetRetryMaxWaitTime` defaults; naming and semantics aligned with `shengyanli1982/retry` (no dependency on it). (F11)
12. `Retry-After` header parsing for 429/503 (seconds and HTTP-date), applied as `max(retryAfter, backoff)` under the retry-wait cap. (F12)
13. Three-layer timeout budget — `SetTotalTimeout` (wraps all attempts), `SetTimeout` (per attempt, fresh child context each time), `SetRetryTimeout` (caps a single backoff wait); built on nested `context.WithTimeout`. (F13)
14. Replayable request-body buffering — engaged only when retries are enabled and the body is a plain reader; `SetBodyStream` is the large-body escape hatch. (F14)
15. Pre-retry body drain — `io.CopyN(io.Discard, body, 256<<10)` + close, aligned with the stdlib threshold, keeping connections reusable across attempts. (F15)

Extension domain (F16–F23):

16. Hook system — 11 independent function-typed hooks HK-001…HK-011, slice-based multi-registration, construction-time write / runtime read-only; zero registered hooks means literal zero dispatch overhead. (F16)
17. Codec registry — `Encoder` / `Decoder` interfaces with `EncoderFunc` / `DecoderFunc` adapters, `SetEncoder` / `SetDecoder`, strict `mime.ParseMediaType` routing, `*CodecError` short-circuit; JSON is the only built-in codec. (F17)
18. `WrapTransport` onion decoration (HK-007) — composable transport wrappers (otelhttp / httpmock / circuit breakers graft here) that coexist with the library's own transport configuration, unlike a wholesale `SetTransport` replacement. (F18)
19. `OnRequestBuilt` raw `*http.Request` escape hatch (HK-010) for signing and similar wire-level needs; replacing the body transfers its lifecycle to the caller. (F19)
20. Stdlib pass-through setters — `SetHTTPClient` / `SetTransport` / `SetTLSClientConfig` / `SetCookieJar` / `SetCheckRedirect` (covers the merged F38 cookie-jar and redirect-policy configuration); retry and timeout semantics stay in force on replaced transports. (F20)
21. Cross-cutting injection points — `SetName`, `SetLogger`, `SetMetricsRecorder`, timeouts, codec registration, `SetErrorOnNon2xx`, `SetRequestBodyLimit` / `SetResponseBodyLimit`, `SetDebug`. (F21)
22. `Hooks()` read-only registration snapshot (`HookSnapshot`) for testability; zero hot-path cost. (F22)
23. Escape switches — `SetReverseResponseHooks` (response-hook ordering, default reverse/onion) and `SetRetryConditionExhaustive` (evaluate all retry conditions without OR short-circuit). (F23)

Observability & ecosystem domain (F24–F28):

24. logr structured logging via `SetLogger`; zero-value safe (`logr.Discard()` default, no output, no cost); logr is the only exempted runtime dependency. (F24)
25. `MetricsRecorder` interface in core (zero dependencies) + `restycontrib/restyprom` Prometheus adapter as a separate module — accepts any `prometheus.Registerer`, fault-tolerant `registerOrReuse` registration, shared-registry safe, nil recorder = zero overhead. (F25)
26. Opt-in `TraceInfo` via `Request.EnableTraceInfo()` / `Response.TraceInfo()` — DNS / TCP / TLS / server / TTFB / total phase timing plus connection metadata (attempt, reused, idle time, remote address) as an immutable value snapshot; zero allocation while disabled. (F26)
27. `Client.Close()` lifecycle — idempotent, releases idle connections and their goroutines, subsequent requests fail fast with `ErrClientClosed`; `Client.Clone()` derives children sharing one connection pool; designed for gs graceful-shutdown registration (`sig.RegisterCancelHandles(client.Close)`). (F27)
28. Error model — sentinel errors (`ErrClientClosed`, `ErrRetryExhausted`, `ErrBodyStreamNoRetry`, `ErrCodecNotFound`, `ErrDecoderNotFound`, `ErrEncoderNotFound`, and friends) + `%w` wrapping + typed errors (`*CodecError`, `*HookError`), all `errors.Is` / `errors.As` friendly. (F28)

Additionally implemented per the convergence report's appendix ruling (the
API-design specification is authoritative over the original §4 verdicts for
these three): Basic/Bearer auth setters `SetBasicAuth` / `SetBearerAuthToken`
(F33), multipart file upload `SetFile` / `SetFiles` / `SetFileFromReader` /
`SetMultipartField` (F34), and debug / curl output `SetDebug` /
`EnableCurlOutput` (F35).

### Known limitations

Ten candidates were ruled OUT of the v1 boundary (convergence report §4); each
ships with a user-extension path instead of a built-in. Items 5–7 were later
flipped to IN by the report's appendix ruling and are implemented in v1.0.0
(listed here to preserve the documented 10-item boundary):

1. **Circuit breaker** (F29) — policy-layer concern; wrap a breaker library (e.g. `sony/gobreaker`) via `WrapTransport`.
2. **Client-side load balancing** (F30) — overlaps DNS / service-mesh infrastructure; rewrite `req.URL.Host` in a custom `http.RoundTripper` installed via `SetTransport`.
3. **SSE / EventSource** (F31) — conflicts with the buffered-body engine model; consume streams via `SetDoNotParseResponse(true)` + `RawBody()`.
4. **Digest authentication** (F32) — security-sensitive challenge–response flow; implementable via `OnBeforeRequest` plus a retry condition on 401.
5. **Basic/Bearer convenience setters** (F33) — originally OUT as one-line header sugar; **implemented in v1.0.0** per the appendix ruling (`SetBasicAuth`, `SetBearerAuthToken`).
6. **File upload/download helpers** (F34) — originally OUT; multipart **upload implemented** per the appendix ruling (`SetFile` family); downloads remain `SetDoNotParseResponse(true)` + `io.Copy`.
7. **Debug mode / curl output** (F35) — originally OUT in favor of logr hooks; **implemented** per the appendix ruling (`SetDebug`, `EnableCurlOutput`).
8. **HTTP/3 (QUIC) / uTLS** (F36) — would add ~15 transitive dependencies; install `http3.RoundTripper` via `SetTransport` if needed, core stays unaware.
9. **High-performance JSON backends** (sonic / jsoniter / easyjson) (F39) — inject a custom `Encoder`/`Decoder` through the codec registry; Go 1.27's `encoding/json/v2` may obsolete the need.
10. **workqueue-based async retry** (F40) — resty is a synchronous request–response library; enqueue failed requests from the `OnError` hook (HK-003) for fire-and-forget retries.

Other deliberate v1 boundaries: JSON is the only built-in codec (form and
multipart bypass the registry); hooks are construction-time only — no runtime
registration (frozen after the first request; `Clone()` to reconfigure);
`Request` / `Response` objects are never pooled (CVE-2023-45286 lesson); no
`unsafe` zero-copy conversions.

Eight items were deferred as v2 MAYBE (convergence report §5), each with a
registered, observable re-evaluation trigger:

1. **M1 — `StandardClient()` reverse export** (expose resty's retry/hook engine as an `*http.Client`-compatible surface). Trigger: ≥2 real ecosystem needs to graft resty onto libraries that only accept `*http.Client`.
2. **M2 — response body buffer pooling**. Trigger: pprof-proven GC hotspot; hard guards required (≤64 KiB cap, double-ended `Reset`, single-`Put` guarantee).
3. **M3 — `restycontrib/restyjson`** (sonic/jsoniter adapter subpackage). Trigger: `encoding/json/v2` GA still insufficient plus frequent user demand.
4. **M4 — `restycontrib/restyretry`** (callback bridge to the retry library). Trigger: demand for unified observability across resty and karta retries.
5. **M5 — `restycontrib/restyqueue`** (workqueue async retry). Trigger: ≥2 fire-and-forget webhook projects in the ecosystem.
6. **M6 — Basic/Bearer setter re-review** (F33). Resolved ahead of its trigger: implemented in v1.0.0 per the appendix ruling.
7. **M7 — RFC 6570 URL templates**. v1 supports only simple `{name}` substitution; trigger: complex URL-building demand.
8. **M8 — copy-on-write runtime hook registration**. Trigger: real demand for dynamically adding/removing hooks at runtime; v1 stays construction-time for the performance budget.
