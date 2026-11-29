package resty

// Hooks() snapshot tests (M2-09).
//
// Assertion SSOT: hook spec §6.1.2 (Discovery: "提供 Hooks() HookSnapshot
// 只读快照…返回的快照 MUST 是深拷贝，MUST NOT 暴露内部切片", appendix F Q5)
// and 13-obs §5.2 (HookSnapshot/HookInfo shape: Index is the position in the
// registration slice, Level is "client" or "request"; a snapshot MUST NOT
// expose hook function pointers). The snapshot covers Client-level
// registries only — Request-level hooks live on each *Request and are not
// reachable from the Client.

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hook9IdentityWrapper is a no-op HK-007 TransportWrapper used to populate
// the Transport registry of a snapshot without altering dispatch.
func hook9IdentityWrapper(rt http.RoundTripper) http.RoundTripper { return rt }

// TestHooks_SnapshotReflectsRegistrations pins the HookInfo content contract
// (13-obs §5.2, hook spec §6.1.2): empty registries report zero-length
// slices, and after registration every snapshot slice holds one entry per
// hook with ascending Index and Level "client".
func TestHooks_SnapshotReflectsRegistrations(t *testing.T) {
	c := New()

	// Fresh client: no registry reports any entry.
	empty := c.Hooks()
	assert.Empty(t, empty.BeforeRequest)
	assert.Empty(t, empty.RequestBuilt)
	assert.Empty(t, empty.AfterResponse)
	assert.Empty(t, empty.AfterDecode)
	assert.Empty(t, empty.OnError)
	assert.Empty(t, empty.RetryCondition)
	assert.Empty(t, empty.OnRetry)
	assert.Empty(t, empty.OnPanic)
	assert.Empty(t, empty.Transport)

	c.OnBeforeRequest(hook9NoopRequestHook).OnBeforeRequest(hook9NoopRequestHook)
	c.OnRequestBuilt(hook9NoopRawRequestHook)
	c.OnAfterResponse(hook9NoopResponseHook)
	c.OnAfterDecode(hook9NoopAfterDecodeHook).OnAfterDecode(hook9NoopAfterDecodeHook)
	c.OnError(hook9NoopErrorHook)
	c.AddRetryCondition(hook9FalseCondition)
	c.OnRetry(hook9NoopRetryHook)
	c.OnPanic(hook9NoopPanicHook)
	c.WrapTransport(hook9IdentityWrapper)

	snap := c.Hooks()
	assert.Equal(t, []HookInfo{{Index: 0, Level: "client"}, {Index: 1, Level: "client"}}, snap.BeforeRequest, "HK-001")
	assert.Equal(t, []HookInfo{{Index: 0, Level: "client"}}, snap.RequestBuilt, "HK-010")
	assert.Equal(t, []HookInfo{{Index: 0, Level: "client"}}, snap.AfterResponse, "HK-002")
	assert.Equal(t, []HookInfo{{Index: 0, Level: "client"}, {Index: 1, Level: "client"}}, snap.AfterDecode, "HK-011")
	assert.Equal(t, []HookInfo{{Index: 0, Level: "client"}}, snap.OnError, "HK-003")
	assert.Equal(t, []HookInfo{{Index: 0, Level: "client"}}, snap.RetryCondition, "HK-004")
	assert.Equal(t, []HookInfo{{Index: 0, Level: "client"}}, snap.OnRetry, "HK-005")
	assert.Equal(t, []HookInfo{{Index: 0, Level: "client"}}, snap.OnPanic, "HK-006")
	assert.Equal(t, []HookInfo{{Index: 0, Level: "client"}}, snap.Transport, "HK-007")
}

// TestHooks_SnapshotMutationDoesNotAffectEngine pins the deep-copy guarantee
// (hook spec §6.1.2: "MUST 是深拷贝，MUST NOT 暴露内部切片"): mutating a
// returned snapshot — in place, by extension or by nil-ing fields — changes
// neither a freshly taken snapshot nor the registries the dispatch engine
// reads.
func TestHooks_SnapshotMutationDoesNotAffectEngine(t *testing.T) {
	var hits atomic.Int32
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	var executed atomic.Int32
	counting := func(context.Context, *Request) error {
		executed.Add(1)
		return nil
	}
	c := newTestClient(t, srv)
	c.OnBeforeRequest(counting).OnBeforeRequest(counting)
	t.Cleanup(hook9ReleaseIdleConns)

	// Mutate the snapshot in every reachable way.
	snap := c.Hooks()
	require.Len(t, snap.BeforeRequest, 2)
	snap.BeforeRequest[0] = HookInfo{Index: 999, Level: "mutated"} // in-place entry write
	snap.BeforeRequest[1].Index = 42                               // field write
	snap.BeforeRequest = append(snap.BeforeRequest, HookInfo{Index: 7, Level: "forged"})
	snap.AfterResponse = nil
	snap.OnPanic = []HookInfo{{Index: -1, Level: "forged"}}

	// A freshly taken snapshot is untouched by the mutations.
	fresh := c.Hooks()
	assert.Equal(t, []HookInfo{{Index: 0, Level: "client"}, {Index: 1, Level: "client"}}, fresh.BeforeRequest,
		"Hooks() returns independent copies — mutation cannot reach the engine state")
	assert.Empty(t, fresh.AfterResponse)
	assert.Empty(t, fresh.OnPanic)

	// The dispatch engine still runs exactly the two registered hooks.
	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, int32(1), hits.Load())
	assert.Equal(t, int32(2), executed.Load(), "both registered HK-001 hooks still dispatch after snapshot mutation")
}
