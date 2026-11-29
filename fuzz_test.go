package resty

// Fuzz seed targets for the parsing layer (14-testing §2.4):
//
//	FuzzURLBuild           -> buildURL (baseURL + path joining)
//	FuzzJSONDecode         -> jsonDecoder.Decode (built-in JSON decode path)
//	FuzzContentTypeRouting -> lookupDecoder (Content-Type registry routing)
//	FuzzHeaderMerge        -> mergeHeaders (client defaults -> request header)
//
// M1 scope is seed-corpus only: `go test -run Fuzz` exercises the f.Add
// seeds as ordinary tests, and `go test ./...` keeps them permanently
// regression-guarded. Long-running campaigns (`-fuzz=FuzzXxx -fuzztime=60s`)
// are a nightly CI concern (14-testing §6 Stage 4) and are NOT executed here.
//
// M2-14: FuzzRetryCondition lands here

import (
	"bytes"
	"errors"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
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
