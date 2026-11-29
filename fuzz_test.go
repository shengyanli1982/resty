package resty

// Fuzz seed targets for the parsing layer (14-testing §2.4):
//
//	FuzzURLBuild           -> buildURL (baseURL + path joining)
//	FuzzJSONDecode         -> jsonDecoder.Decode (built-in JSON decode path)
//	FuzzContentTypeRouting -> lookupDecoder (Content-Type registry routing)
//	FuzzHeaderMerge        -> mergeHeaders (client defaults -> request header)
//	FuzzRetryCondition     -> evaluateRetryConditions + parseRetryAfter
//	                         (HK-004 evaluation and Retry-After parsing)
//
// M1 scope is seed-corpus only: `go test -run Fuzz` exercises the f.Add
// seeds as ordinary tests, and `go test ./...` keeps them permanently
// regression-guarded. Long-running campaigns (`-fuzz=FuzzXxx -fuzztime=60s`)
// are a nightly CI concern (14-testing §6 Stage 4) and are NOT executed here.

import (
	"bytes"
	"context"
	"errors"
	"math"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// fuzzURLJoinRef is the naive reference implementation of the buildURL join
// rule (14-testing T-95/T-96, util.go doc): exactly one "/" at the junction,
// duplicate slash dropped, missing slash inserted. The fuzz target asserts
// the optimized strings.Builder implementation against this reference.
func fuzzURLJoinRef(baseURL, path string) string {
	switch {
	case strings.HasSuffix(baseURL, "/") && strings.HasPrefix(path, "/"):
		return baseURL + path[1:]
	case !strings.HasSuffix(baseURL, "/") && path != "" && !strings.HasPrefix(path, "/"):
		return baseURL + "/" + path
	default:
		return baseURL + path
	}
}

// FuzzURLBuild asserts buildURL never panics and always produces the
// documented join result: pass-through for empty baseURL / absolute path,
// single-slash junction otherwise. "产出合法 URL 或返回 error" (14-testing
// §2.4) is formalized as: whenever both inputs are individually parsable by
// url.Parse, the joined result must be parsable too (buildURL is total and
// has no error return, so an unparsable output from parsable inputs would be
// a robustness defect).
func FuzzURLBuild(f *testing.F) {
	f.Add("http://x.com/api", "/users")
	f.Add("http://x.com/api", "users")
	f.Add("http://x.com/api/", "/users")
	f.Add("http://x.com/api/", "users")
	f.Add("", "/users")
	f.Add("http://x.com", "")
	f.Add("http://x.com", "http://y.org/z?q=1")
	f.Add("http://x.com/base", "/p?a=b#frag")

	f.Fuzz(func(t *testing.T, baseURL, path string) {
		got := buildURL(baseURL, path)

		// Invariant: pure function => deterministic.
		if again := buildURL(baseURL, path); again != got {
			t.Fatalf("buildURL not deterministic: %q vs %q (baseURL=%q path=%q)",
				got, again, baseURL, path)
		}

		// Invariant: empty base or absolute path passes through verbatim.
		if baseURL == "" || isAbsoluteURL(path) {
			if got != path {
				t.Fatalf("pass-through violated: got %q, want %q", got, path)
			}
			return
		}

		// Invariant: junction normalization matches the naive reference.
		if want := fuzzURLJoinRef(baseURL, path); got != want {
			t.Fatalf("join mismatch: got %q, want %q (baseURL=%q path=%q)",
				got, want, baseURL, path)
		}

		// Invariant: parsable inputs must yield a parsable URL.
		if _, err := url.Parse(baseURL); err == nil {
			if _, err := url.Parse(path); err == nil {
				if _, err := url.Parse(got); err != nil {
					t.Fatalf("joined URL unparsable: %q (baseURL=%q path=%q): %v",
						got, baseURL, path, err)
				}
			}
		}
	})
}

// FuzzJSONDecode feeds random byte streams through the built-in JSON decode
// path. Invariants (14-testing §2.4): MUST NOT panic (a panic fails the test
// process anyway); the outcome is either an error or a decoded value, and it
// is deterministic — decoding the same input twice yields the same
// error/success state and, on success, deeply equal values. Partial results
// accompanied by an error are allowed by the encoding/json contract and are
// deliberately not asserted.
func FuzzJSONDecode(f *testing.F) {
	f.Add([]byte(`{"a":1}`))
	f.Add([]byte(`[1,2,3]`))
	f.Add([]byte(`"str"`))
	f.Add([]byte(`123`))
	f.Add([]byte(`true`))
	f.Add([]byte(`null`))
	f.Add([]byte(`{}`))
	f.Add([]byte(``))
	f.Add([]byte(`{"a":`))                          // truncated object
	f.Add([]byte("\xff\xfe{}"))                     // invalid UTF-8 prefix
	f.Add([]byte(`123456789012345678901234567890`)) // big number

	f.Fuzz(func(t *testing.T, data []byte) {
		dec := jsonDecoder{}

		var v1 any
		err1 := dec.Decode(bytes.NewReader(data), &v1)

		var v2 any
		err2 := dec.Decode(bytes.NewReader(data), &v2)

		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("non-deterministic outcome for %q: err1=%v err2=%v", data, err1, err2)
		}
		if err1 == nil && !reflect.DeepEqual(v1, v2) {
			t.Fatalf("non-deterministic value for %q: %#v vs %#v", data, v1, v2)
		}
	})
}

// FuzzContentTypeRouting feeds random Content-Type strings through the codec
// registry routing (lookupDecoder, 11-api §6 C1/C2/C4). Invariants: MUST NOT
// panic; routing is deterministic; a hit returns exactly the registered JSON
// decoder and the input normalizes to the registry key; a miss returns the
// full *CodecError contract (Op="decode", NotFound=true, ContentType carries
// the normalized key or the raw input on parse failure, errors.Is matches
// ErrCodecNotFound).
func FuzzContentTypeRouting(f *testing.F) {
	f.Add("application/json")
	f.Add("APPLICATION/JSON")
	f.Add("application/json; charset=utf-8")
	f.Add(`application/json; boundary="b"`)
	f.Add("text/plain")
	f.Add("")
	f.Add("application/json; charset=") // malformed parameter
	f.Add("multipart/form-data; boundary=----x")

	f.Fuzz(func(t *testing.T, contentType string) {
		registry := map[string]Decoder{"application/json": jsonDecoder{}}

		dec1, cErr1 := lookupDecoder(registry, contentType)
		dec2, cErr2 := lookupDecoder(registry, contentType)

		// Invariant: deterministic routing.
		if (cErr1 == nil) != (cErr2 == nil) {
			t.Fatalf("non-deterministic routing for %q: %v vs %v", contentType, cErr1, cErr2)
		}
		if dec1 != dec2 {
			t.Fatalf("non-deterministic decoder for %q: %v vs %v", contentType, dec1, dec2)
		}
		if cErr1 != nil && cErr1.Error() != cErr2.Error() {
			t.Fatalf("non-deterministic error for %q: %q vs %q",
				contentType, cErr1.Error(), cErr2.Error())
		}

		key, parseOK := codecKey(contentType)

		if cErr1 == nil {
			// Hit: must be the registered decoder, and the input must
			// normalize exactly to the registry key.
			if dec1 != Decoder(jsonDecoder{}) {
				t.Fatalf("unexpected decoder for %q: %v", contentType, dec1)
			}
			if !parseOK || key != "application/json" {
				t.Fatalf("hit without normalized key for %q: key=%q ok=%v",
					contentType, key, parseOK)
			}
			return
		}

		// Miss: full *CodecError contract (C-02).
		if cErr1.Op != "decode" {
			t.Fatalf("Op=%q, want %q (contentType=%q)", cErr1.Op, "decode", contentType)
		}
		if !cErr1.NotFound {
			t.Fatalf("NotFound=false on miss (contentType=%q)", contentType)
		}
		if !errors.Is(cErr1, ErrCodecNotFound) {
			t.Fatalf("errors.Is(ErrCodecNotFound)=false (contentType=%q)", contentType)
		}
		wantCT := contentType // unparsable: raw input kept for debugging
		if parseOK {
			wantCT = key // parsable but unregistered: normalized key
		}
		if cErr1.ContentType != wantCT {
			t.Fatalf("ContentType=%q, want %q (input=%q)", cErr1.ContentType, wantCT, contentType)
		}
	})
}

// FuzzHeaderMerge feeds random key/value pairs through mergeHeaders. The src
// map holds two fuzzed entries; dst is pre-populated with the second key so
// the "dst values win" rule (11-api §2.2, T-97) is always exercised.
// Invariants: MUST NOT panic; src is never mutated; pre-existing dst values
// survive untouched; src-only keys are copied with equal values; the merge is
// deterministic; copied values are not aliased with src (mutating dst must
// not write through into src).
func FuzzHeaderMerge(f *testing.F) {
	f.Add("X-A", "1", "X-B", "2")
	f.Add("X-B", "src", "X-B", "other") // both src entries share one canonical key
	f.Add("", "empty-key", "X-Empty", "")
	f.Add("content-type", "application/json", "Content-Type", "text/plain")
	f.Add("X-Multi", "a", "x-multi", "b")

	f.Fuzz(func(t *testing.T, k1, v1, k2, v2 string) {
		src := http.Header{}
		src.Add(k1, v1)
		src.Add(k2, v2)
		srcBefore := src.Clone()

		const preset = "dst-preset"
		newDst := func() http.Header {
			dst := http.Header{}
			dst.Add(k2, preset)
			return dst
		}
		dst := newDst()

		mergeHeaders(dst, src)

		// Invariant: src untouched (read-only merge source).
		if !reflect.DeepEqual(src, srcBefore) {
			t.Fatalf("src mutated: before=%v after=%v", srcBefore, src)
		}

		// Invariant: dst wins — the preset value for k2 is untouched.
		ck2 := http.CanonicalHeaderKey(k2)
		if got := dst[ck2]; !reflect.DeepEqual(got, []string{preset}) {
			t.Fatalf("dst-wins violated for key %q: %v", ck2, got)
		}

		// Invariant: every src-only key is copied with equal values.
		for k, v := range src {
			if k == ck2 {
				continue
			}
			if got := dst[k]; !reflect.DeepEqual(got, v) {
				t.Fatalf("copy mismatch for key %q: src=%v dst=%v", k, v, got)
			}
		}

		// Invariant: determinism — a fresh dst merges to the same result.
		dst2 := newDst()
		mergeHeaders(dst2, src)
		if !reflect.DeepEqual(dst, dst2) {
			t.Fatalf("non-deterministic merge: %v vs %v", dst, dst2)
		}

		// Invariant: no aliasing — mutating copied dst slices must not
		// write through into src.
		for k, vals := range dst {
			if k == ck2 {
				continue
			}
			for i := range vals {
				vals[i] = "mutated"
			}
		}
		if !reflect.DeepEqual(src, srcBefore) {
			t.Fatalf("dst writes aliased into src: before=%v after=%v", srcBefore, src)
		}
	})
}

// FuzzRetryCondition feeds random Response status codes + error combinations
// through the HK-004 retry-decision path (14-testing §2.4: "随机 Response
// 状态码 + error 组合 → MUST NOT panic；返回 bool") and random Retry-After
// header values through its parser (F12, RFC 9110 §10.2.3 — the two legal
// formats delay-seconds and HTTP-date, every other input a silent fallback).
//
// Invariants:
//   - MUST NOT panic (a panic fails the fuzz run anyway; the seeds exercise
//     nil-ish, negative, oversized and malformed inputs).
//   - evaluateRetryConditions returns a bool that is EXACTLY the OR of the
//     registered predicates — the engine MUST NOT invent a retry decision of
//     its own (hook spec §4.1.1 HK-004 is the only retry signal path) — and
//     it does so deterministically.
//   - parseRetryAfter never returns a negative duration; its ok flag is
//     deterministic; a parsable delay-seconds value yields exactly
//     N*time.Duration(time.Second) with saturation instead of overflow; an
//     HTTP-date clamps into [0, time.Until(date)+slack]; anything unparsable
//     silently falls back to (0, false).
func FuzzRetryCondition(f *testing.F) {
	f.Add(200, "", false)
	f.Add(500, "", false)
	f.Add(503, "120", true)
	f.Add(429, "Wed, 21 Oct 2026 07:28:00 GMT", false)
	f.Add(301, "Wed, 21 Oct 2015 07:28:00 GMT", false) // past HTTP-date → clamp to 0
	f.Add(500, "-5", true)                             // negative seconds → fallback path
	f.Add(200, "garbage", false)
	f.Add(0, "", true)
	f.Add(-1, "0", false)
	f.Add(599, "99999999999999999999", true) // delay-seconds overflow → saturate
	f.Add(1000, "1.5", false)                // non-integer seconds → not delay-seconds

	f.Fuzz(func(t *testing.T, statusCode int, retryAfter string, hasErr bool) {
		c := New()
		// One status-based predicate: the decision must mirror it exactly.
		c.AddRetryCondition(func(_ context.Context, _ *Request, resp *Response, _ error) bool {
			return resp != nil && resp.StatusCode() >= 500
		})
		r := c.R()

		header := http.Header{}
		if retryAfter != "" {
			header.Set("Retry-After", retryAfter)
		}
		raw := &http.Response{StatusCode: statusCode, Header: header}
		resp := newResponse(r, raw, nil, time.Time{}, nil)

		var err error
		if hasErr {
			err = errors.New("fuzz-retry-condition")
		}

		// HK-004 evaluation: bool result == OR of the user predicates,
		// deterministic across calls (engine adds no hidden decision).
		want := statusCode >= 500
		got := evaluateRetryConditions(context.Background(), r, resp, err, nil)
		if got != want {
			t.Fatalf("retry decision %v != predicate OR %v (status=%d hasErr=%v)",
				got, want, statusCode, hasErr)
		}
		if again := evaluateRetryConditions(context.Background(), r, resp, err, nil); again != got {
			t.Fatalf("non-deterministic retry decision for status=%d: %v vs %v", statusCode, got, again)
		}

		// Retry-After parsing (F12): never negative, deterministic ok flag.
		d, ok := parseRetryAfter(resp)
		if d < 0 {
			t.Fatalf("negative duration %v for Retry-After %q", d, retryAfter)
		}
		d2, ok2 := parseRetryAfter(resp)
		if ok != ok2 {
			t.Fatalf("non-deterministic ok flag for Retry-After %q: %v vs %v", retryAfter, ok, ok2)
		}

		if secs, perr := strconv.ParseInt(retryAfter, 10, 64); perr == nil && secs >= 0 {
			// Format 1 — delay-seconds (RFC 9110 §10.2.3): exact oracle,
			// saturating at max Duration instead of wrapping negative.
			if !ok {
				t.Fatalf("delay-seconds %q MUST parse", retryAfter)
			}
			const maxSecs = int64(math.MaxInt64 / int64(time.Second))
			wantD := time.Duration(secs) * time.Second
			if secs > maxSecs {
				wantD = time.Duration(math.MaxInt64)
			}
			if d != wantD {
				t.Fatalf("delay-seconds %q → %v, want %v", retryAfter, d, wantD)
			}
			if d != d2 {
				t.Fatalf("non-deterministic duration for delay-seconds %q: %v vs %v", retryAfter, d, d2)
			}
		} else if when, perr := http.ParseTime(retryAfter); perr == nil {
			// Format 2 — HTTP-date: duration until the instant, clamped to
			// 0 when it already passed. Time-relative, so bound instead of
			// comparing exactly.
			if !ok {
				t.Fatalf("HTTP-date %q MUST parse", retryAfter)
			}
			if until := time.Until(when); until <= 0 {
				if d > time.Second {
					t.Fatalf("past HTTP-date %q MUST clamp to ~0, got %v", retryAfter, d)
				}
			} else if d > until+time.Second {
				t.Fatalf("future HTTP-date %q: d=%v exceeds time.Until=%v", retryAfter, d, until)
			}
		} else {
			// Everything else (missing, empty, negative, malformed) fails
			// silently so the caller falls back to the configured backoff.
			if ok || d != 0 {
				t.Fatalf("unparsable Retry-After %q MUST fall back to (0,false), got (%v,%v)",
					retryAfter, d, ok)
			}
		}
	})
}
