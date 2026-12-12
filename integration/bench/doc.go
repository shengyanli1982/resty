// Package bench hosts the competitive client benchmarks of milestone M4
// (20-roadmap §6.1): this repository's resty vs bare stdlib vs go-resty v3
// (resty.dev/v3) vs imroc/req v3, measured on the two headline scenarios
// aligned with the core B1/B2 calibers — simple GET (full body read) and
// POST + JSON body encode.
//
// The benchmark file compare_test.go is isolated behind the "bench_compare"
// build tag because it pulls heavyweight third-party dependencies that the
// integration module MUST NOT require by default. With the tag unset (the
// default) this package contains only documentation, so `go build ./...`,
// `go vet ./...` and `go test ./...` are unaffected.
//
// # Prerequisites
//
// The integration module's go.mod must require (versions used for the
// published docs/benchmark.md run, 2026-11-30):
//
//	github.com/shengyanli1982/resty  (replace => ../.. until v1.0.0 is tagged)
//	resty.dev/v3                     v3.0.0-rc.4
//	github.com/imroc/req/v3          v3.61.0
//
// Note: go-resty v3 declares its module path as resty.dev/v3 (vanity URL);
// requiring github.com/go-resty/resty/v3 fails with a module-path mismatch.
//
// # Running
//
// Development iteration (fast):
//
//	go test ./integration/bench -tags bench_compare -run='^$' -bench=. \
//		-benchmem -count=3 -benchtime=1s
//
// Official measurement (feeds docs/benchmark.md):
//
//	go test ./integration/bench -tags bench_compare -run='^$' -bench=. \
//		-benchmem -count=10 -benchtime=2s | tee bench.txt
//	benchstat bench.txt
//
// Significance between two clients (acceptance #7): split bench.txt per
// benchmark, normalize the names, then compare, e.g.
//
//	grep Compare_GoRestyV3_Get bench.txt | sed 's/Compare_GoRestyV3_Get/B/' > old.txt
//	grep Compare_Resty_Get     bench.txt | sed 's/Compare_Resty_Get/B/'     > new.txt
//	benchstat old.txt new.txt   # allocs/op delta with p-value
//
// # Measurement caliber
//
// Every benchmark talks to the same out-of-process httptest server (re-exec
// of the test binary, the core package's D-22 topology), so only client-side
// allocations are counted; the full http.Transport path over loopback TCP is
// preserved and no mock transports are used (12-perf §5.2). All four clients
// fully read the response body on both scenarios; see compare_test.go for the
// per-library idiomatic configuration and the go-resty v3 body-ownership
// note (its AutoParse middleware leaves the body unread when no Result is
// set, which breaks keep-alive reuse unless the caller reads it).
package bench
