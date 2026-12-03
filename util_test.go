package resty

// Utility-function tests for util.go plus appendQuery (a middleware.go symbol,
// testable in-package).
//
// SSOT: docs/design/14-testing-strategy.md §3.2 (T-95/T-96 URL join, T-110
// path params), docs/design/11-api-design.md §2.2/§3.1 (dst-wins merge, query
// precedence) and docs/design/12-performance-resource-safety.md §3.2
// (drainAndClose 256 KiB threshold). Assertions follow the design documents,
// never the implementation.
//
// Helpers in this file carry the utl* prefix and are confined here so the
// parallel same-package test waves never collide (C-12).

import (
	"bytes"
	"io"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// utlCountingReadCloser counts the bytes drained from it and the number of
// Close calls, used to pin the drainAndClose 256 KiB threshold (12-perf §3.2).
type utlCountingReadCloser struct {
	r        io.Reader
	read     atomic.Int64
	closeCnt atomic.Int32
}

// Read delegates to the wrapped reader and accumulates the byte count.
func (c *utlCountingReadCloser) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.read.Add(int64(n))
	return n, err
}

// Close records the call and always returns nil.
func (c *utlCountingReadCloser) Close() error {
	c.closeCnt.Add(1)
	return nil
}

// TestUtil_BuildURL covers T-95 (a relative path joins the base URL) and T-96
// (an absolute URL bypasses the join and is returned as-is).
func TestUtil_BuildURL(t *testing.T) {
	tests := []struct {
		name    string
		baseURL string
		path    string
		want    string
	}{
		{name: "relative path joins base (T-95)", baseURL: "http://x.com/api", path: "/users", want: "http://x.com/api/users"},
		{name: "absolute URL bypasses base (T-96)", baseURL: "http://x.com", path: "http://y.com/z", want: "http://y.com/z"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, buildURL(tt.baseURL, tt.path))
		})
	}
}

// TestUtil_DrainAndClose_256KiBThreshold pins the drain cap (12-perf §3.2): a
// body larger than 256 KiB is drained by at most 256 KiB and then closed
// exactly once.
func TestUtil_DrainAndClose_256KiBThreshold(t *testing.T) {
	const total = 300 * 1024 // 300 KiB, deliberately above the 256 KiB cap
	body := &utlCountingReadCloser{r: bytes.NewReader(make([]byte, total))}

	drainAndClose(body)

	require.Equal(t, int64(256<<10), body.read.Load(),
		"drain MUST stop at the 256 KiB cap (12-perf §3.2)")
	require.Equal(t, int32(1), body.closeCnt.Load(),
		"the body MUST be closed exactly once")
}

// TestUtil_MergeHeaders_DstWins covers the dst-wins merge (T-97): a key
// already present in dst keeps its dst value, a key missing from dst is filled
// from src, and an unrelated dst key is preserved.
func TestUtil_MergeHeaders_DstWins(t *testing.T) {
	dst := http.Header{}
	dst.Set("X-A", "dst-a")
	dst.Set("X-Keep", "k")
	src := http.Header{}
	src.Set("X-A", "src-a") // conflict: dst MUST win
	src.Set("X-B", "src-b") // missing in dst: filled from src

	mergeHeaders(dst, src)

	require.Equal(t, "dst-a", dst.Get("X-A"), "dst value MUST win on conflict (T-97)")
	require.Equal(t, "src-b", dst.Get("X-B"), "a key missing from dst MUST be filled from src")
	require.Equal(t, "k", dst.Get("X-Keep"), "an unrelated dst key MUST be preserved")
}

// TestUtil_ApplyPathParams covers {name} substitution (T-110) plus the two
// edges named in the task card: an unmatched placeholder is kept verbatim and
// a param without a placeholder is ignored.
func TestUtil_ApplyPathParams(t *testing.T) {
	tests := []struct {
		name   string
		url    string
		params map[string]string
		want   string
	}{
		{name: "all placeholders replaced (T-110)", url: "/users/{id}/posts/{pid}", params: map[string]string{"id": "1", "pid": "2"}, want: "/users/1/posts/2"},
		{name: "unmatched placeholder kept verbatim", url: "/users/{id}/posts/{pid}", params: map[string]string{"id": "1"}, want: "/users/1/posts/{pid}"},
		{name: "extra params ignored", url: "/users/{id}", params: map[string]string{"id": "1", "extra": "z"}, want: "/users/1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, applyPathParams(tt.url, tt.params))
		})
	}
}

// TestUtil_AppendQuery covers query merging: request-level values win over the
// client-level defaults for the same key (mirrors the T-97 dst-wins header
// merge), the separator degrades from "?" to "&" when the URL already carries
// a query, and no parameters leave the URL unchanged (B1 budget).
func TestUtil_AppendQuery(t *testing.T) {
	tests := []struct {
		name   string
		u      string
		client url.Values
		req    url.Values
		want   string
	}{
		{name: "no params returns url unchanged", u: "http://x/api", client: nil, req: nil, want: "http://x/api"},
		{name: "client params appended", u: "http://x/api", client: url.Values{"a": {"1"}}, req: nil, want: "http://x/api?a=1"},
		{name: "request params appended", u: "http://x/api", client: nil, req: url.Values{"b": {"2"}}, want: "http://x/api?b=2"},
		{name: "request wins over client on conflict", u: "http://x/api", client: url.Values{"k": {"client"}}, req: url.Values{"k": {"req"}}, want: "http://x/api?k=req"},
		{name: "merged params sorted", u: "http://x/api", client: url.Values{"a": {"1"}}, req: url.Values{"b": {"2"}}, want: "http://x/api?a=1&b=2"},
		{name: "existing query uses ampersand", u: "http://x/api?z=0", client: url.Values{"a": {"1"}}, req: nil, want: "http://x/api?z=0&a=1"},
		// batch-C C3 (RFC 3986 §3.5): the fragment MUST stay the last
		// component — appending after "#frag" would silently swallow the
		// parameters into the fragment (server-side RawQuery stays empty).
		{name: "query lands before fragment", u: "http://x/p#frag", client: nil, req: url.Values{"a": {"1"}}, want: "http://x/p?a=1#frag"},
		{name: "existing query and fragment", u: "http://x/p?x=1#frag", client: url.Values{"a": {"1"}}, req: nil, want: "http://x/p?x=1&a=1#frag"},
		{name: "empty fragment stays last", u: "http://x/p#", client: nil, req: url.Values{"a": {"1"}}, want: "http://x/p?a=1#"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, appendQuery(tt.u, tt.client, tt.req))
		})
	}
}
