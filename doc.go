// Package resty provides a minimal, resource-safe HTTP client for Go.
//
// resty is the unified HTTP layer for the shengyanli1982 ecosystem. Resource
// safety is its first design goal: the engine buffers and closes every
// response body at a single defer point — on success, error, panic and
// cancellation paths alike — so callers never leak bodies or connections.
// The streaming escape hatches ((*Request).SetDoNotParseResponse,
// (*Request).SetBodyStream and the HK-010 wire hooks) transfer the
// corresponding responsibility to the caller; each one's GoDoc states the
// exact contract.
//
// resty wraps net/http with a chainable API, engine-managed cleanup,
// retries with replayable bodies and eleven typed hook extension points
// (HK-001…HK-011) registered at construction time and read-only at runtime.
// A client with no hooks pays zero dispatch overhead. JSON encoding and
// decoding are built in; every other Content-Type routes through the
// Encoder/Decoder registries with strict MIME matching and no silent
// fallback — an unmatched Content-Type short-circuits with a *CodecError.
// The only runtime dependency of the core package is github.com/go-logr/logr.
//
// Minimal usage (see example_test.go and the README for the full tour):
//
//	client := resty.New().SetBaseURL("https://api.example.com")
//	defer client.Close() // releases idle connections and their goroutines
//
//	var user User
//	resp, err := client.R().SetResult(&user).Get("/users/7")
//	if err != nil {
//		return err
//	}
//	fmt.Println(resp.StatusCode(), user.Name)
package resty
