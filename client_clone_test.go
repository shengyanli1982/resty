package resty

// Client.Clone unit tests (M1-11).
//
// Assertion SSOT: 14-testing §3.2.1 T-94 and 11-api §2.1 ("Clone 深拷贝
// Client：复制全部配置与 Hook/Codec 注册切片，共享底层 *http.Client").
// M1 adaptation per Orchestrator ruling: the Hook registries arrive in M2-01,
// so deep-copy independence is pinned on the configuration and the codec
// registries; the shared *http.Client assertion is unchanged.

import (
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cloneStubEncoder is a distinguishable Encoder stub: the tag makes instances
// comparable by value, so registry entries can be identity-checked without
// relying on func-value comparison. Local to this file (C-12).
type cloneStubEncoder struct{ tag string }

// Encode implements Encoder and does nothing.
func (cloneStubEncoder) Encode(w io.Writer, v any) error { return nil }

// cloneStubDecoder is the Decoder counterpart of cloneStubEncoder.
type cloneStubDecoder struct{ tag string }

// Decode implements Decoder and does nothing.
func (cloneStubDecoder) Decode(r io.Reader, v any) error { return nil }

// TestClient_Clone_IndependentHooks is T-94: Clone shares the underlying
// *http.Client (one connection pool) while configuration and codec
// registrations are deep-copied, so mutations on either side never write
// through to the other.
func TestClient_Clone_IndependentHooks(t *testing.T) {
	newConfiguredParent := func() *Client {
		return New().
			SetBaseURL("http://parent.example").
			SetName("parent").
			SetHeader("X-A", "parent").
			SetQueryParam("q", "parent").
			SetCookie(&http.Cookie{Name: "c", Value: "parent"}).
			SetErrorOnNon2xx(true).
			SetRequestBodyLimit(11).
			SetEncoder("application/xml", cloneStubEncoder{tag: "parent"}).
			SetDecoder("application/xml", cloneStubDecoder{tag: "parent"})
	}

	t.Run("shares http.Client and copies configuration", func(t *testing.T) {
		parent := newConfiguredParent()
		clone := parent.Clone()

		// The connection pool is shared on purpose (11-api §2.1).
		assert.Same(t, parent.httpClient, clone.httpClient)

		// Configuration values and registries are copied at Clone time.
		assert.Equal(t, parent.baseURL, clone.baseURL)
		assert.Equal(t, parent.name, clone.name)
		assert.Equal(t, parent.errorOnNon2xx, clone.errorOnNon2xx)
		assert.Equal(t, parent.requestBodyLimit, clone.requestBodyLimit)
		assert.Equal(t, "parent", clone.headers.Get("X-A"))
		assert.Equal(t, "parent", clone.queryParams.Get("q"))
		require.Len(t, clone.cookies, 1)
		assert.Equal(t, "parent", clone.cookies[0].Value)
		assert.NotSame(t, parent.cookies[0], clone.cookies[0])
		assert.Equal(t, cloneStubEncoder{tag: "parent"}, clone.encoders["application/xml"])
		assert.Equal(t, cloneStubDecoder{tag: "parent"}, clone.decoders["application/xml"])
	})

	t.Run("clone mutations do not affect parent", func(t *testing.T) {
		parent := newConfiguredParent()
		clone := parent.Clone()

		clone.SetBaseURL("http://clone.example").
			SetName("clone").
			SetHeader("X-A", "clone").
			SetHeader("X-B", "clone").
			SetQueryParam("q", "clone").
			SetCookie(&http.Cookie{Name: "c", Value: "clone"}).
			SetErrorOnNon2xx(false).
			SetRequestBodyLimit(22).
			SetEncoder("application/xml", cloneStubEncoder{tag: "clone"}).
			SetDecoder("text/csv", cloneStubDecoder{tag: "clone"}).
			SetEncoder("text/csv", cloneStubEncoder{tag: "clone"})

		assert.Equal(t, "http://parent.example", parent.baseURL)
		assert.Equal(t, "parent", parent.name)
		assert.Equal(t, "parent", parent.headers.Get("X-A"))
		assert.Empty(t, parent.headers.Get("X-B"))
		assert.Equal(t, "parent", parent.queryParams.Get("q"))
		require.Len(t, parent.cookies, 1)
		assert.Equal(t, "parent", parent.cookies[0].Value)
		assert.True(t, parent.errorOnNon2xx)
		assert.Equal(t, int64(11), parent.requestBodyLimit)
		// The inherited registry entry keeps the parent-side instance and no
		// clone-side registration leaked into the parent maps.
		assert.Equal(t, cloneStubEncoder{tag: "parent"}, parent.encoders["application/xml"])
		assert.NotContains(t, parent.encoders, "text/csv")
		assert.NotContains(t, parent.decoders, "text/csv")
	})

	t.Run("parent mutations do not affect clone", func(t *testing.T) {
		parent := newConfiguredParent()
		clone := parent.Clone()

		parent.SetBaseURL("http://parent2.example").
			SetHeader("X-A", "parent2").
			SetQueryParam("q", "parent2").
			SetEncoder("application/json", cloneStubEncoder{tag: "parent2"}).
			SetDecoder("application/json", cloneStubDecoder{tag: "parent2"})
		parent.cookies[0].Value = "mutated"

		assert.Equal(t, "http://parent.example", clone.baseURL)
		assert.Equal(t, "parent", clone.headers.Get("X-A"))
		assert.Equal(t, "parent", clone.queryParams.Get("q"))
		assert.Equal(t, "parent", clone.cookies[0].Value)
		assert.Equal(t, cloneStubEncoder{tag: "parent"}, clone.encoders["application/xml"])
		// The clone keeps its own copy of the inherited built-in JSON codec.
		assert.Equal(t, jsonEncoder{}, clone.encoders["application/json"])
		assert.Equal(t, jsonDecoder{}, clone.decoders["application/json"])
	})
}
