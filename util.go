package resty

import (
	"io"
	"net/http"
	"strings"
)

// buildURL joins baseURL and path into the final request URL.
//
// Join semantics (14-testing T-95/T-96):
//   - An absolute path (one starting with a URL scheme, e.g. "http://y/z")
//     is returned as-is and never joined with baseURL.
//   - An empty baseURL returns path unchanged.
//   - Otherwise baseURL and path are concatenated with exactly one "/" at
//     the junction: a duplicate slash is dropped and a missing one inserted.
//
// buildURL sits on the request hot path, so it is implemented with
// strings.Builder + Grow and MUST NOT use fmt (12-perf §2.4). Query strings
// are out of scope; callers append "?" + url.Values.Encode() themselves.
func buildURL(baseURL, path string) string {
	if baseURL == "" || isAbsoluteURL(path) {
		return path
	}

	baseSlash := strings.HasSuffix(baseURL, "/")
	pathSlash := strings.HasPrefix(path, "/")

	var b strings.Builder
	b.Grow(len(baseURL) + len(path) + 1)
	b.WriteString(baseURL)
	switch {
	case baseSlash && pathSlash:
		b.WriteString(path[1:])
	case !baseSlash && path != "" && !pathSlash:
		b.WriteByte('/')
		b.WriteString(path)
	default:
		b.WriteString(path)
	}
	return b.String()
}

// isAbsoluteURL reports whether u begins with a URL scheme ("scheme:").
// It scans only the prefix before the first '/', '?' or '#' and allocates
// nothing, unlike url.Parse.
func isAbsoluteURL(u string) bool {
	for i := 0; i < len(u); i++ {
		switch u[i] {
		case ':':
			return i > 0
		case '/', '?', '#':
			return false
		}
	}
	return false
}

// mergeHeaders merges default headers from src into dst. Keys already present
// in dst are left untouched, so dst values win over src values: callers apply
// request-level headers first, then merge client-level defaults to fill the
// gaps (11-api §2.2, T-97).
//
// dst must be non-nil (e.g. http.Request.Header); src may be nil (lazy
// initialization, 12-perf §2.1). Both maps are expected to hold canonical
// keys as produced by http.Header.Set/Add. Values are copied instead of
// aliased, so later per-request mutations of dst can never write into the
// shared client-level src map.
func mergeHeaders(dst, src http.Header) {
	for k, v := range src {
		if dst[k] != nil {
			continue
		}
		dst[k] = append(dst[k], v...)
	}
}

// applyPathParams replaces {name} placeholders in url with values from params
// (11-api §3.1, T-110: "/users/{id}/posts/{pid}" + {"id":"1","pid":"2"} →
// "/users/1/posts/2"). Placeholders without a matching param are kept
// verbatim. Only the simple {name} template is supported (04-conv F03: no
// regex, no RFC 6570).
//
// The scan is single-pass over a grown strings.Builder and returns url
// unchanged, without allocating, when it contains no '{' or params is empty.
func applyPathParams(url string, params map[string]string) string {
	open := strings.IndexByte(url, '{')
	if open < 0 || len(params) == 0 {
		return url
	}

	var b strings.Builder
	b.Grow(len(url))
	for open >= 0 {
		rest := url[open:]
		closed := strings.IndexByte(rest, '}')
		if closed < 0 {
			break
		}
		name := rest[1:closed]
		if v, ok := params[name]; ok {
			b.WriteString(url[:open])
			b.WriteString(v)
		} else {
			b.WriteString(url[:open+closed+1])
		}
		url = rest[closed+1:]
		open = strings.IndexByte(url, '{')
	}
	b.WriteString(url)
	return b.String()
}

// drainAndClose drains at most 256 KiB from body and closes it, allowing the
// underlying connection to be reused by net/http. It is the engine's single
// cleanup primitive registered via defer (12-perf §3.1/§3.2, contract C-08).
//
// The 256 KiB cap matches the stdlib Transport constant maxPostCloseReadBytes;
// bodies beyond the cap or drain timeouts make net/http close the connection
// instead of reusing it, which needs no extra handling here (roadmap §9.7).
// All errors are ignored by contract and a nil body is a no-op.
func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	// Drain at most 256 KiB (aligned with the stdlib threshold).
	_, _ = io.CopyN(io.Discard, body, 256<<10)
	_ = body.Close()
}
