package resty

// Client-level hook registration API tests (M2-10).
//
// Assertion SSOT: hook spec §6.1.1 (registration rules), §6.1.2 (Hooks()
// snapshot), §6.1.4 + appendix B.9 (Plugin probing, T-23/T-24), §6.3.1
// (registration-order stacking) and docs/design/11-api-design.md §2.3;
// the HookSnapshot/HookInfo shape is specified by docs/design/13-observability.md
// §5.2. Engine dispatch behavior (short-circuit, panic recovery, reverse
// post-hook order, transport chain composition) belongs to the M2-09 wave
// (hook_engine_test.go) and is deliberately not asserted here beyond what the
// registration/stacking semantics require.
//
// All helpers in this file carry the m210 prefix: hookRecorder had not landed
// in testutil_test.go in this snapshot (M2-09 runs in parallel), so the
// recording helpers are temporary local implementations to be reconciled by
// the Orchestrator after the merge.

import (
	"context"
	"net/http"
	"sync"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// m210Recorder records hook invocation labels in call order. It is the local
// stand-in for the shared hookRecorder (14-testing §4.4) which M2-09 delivers
// in parallel; the mutex keeps it safe under -race if a hook ever runs on
// another goroutine.
type m210Recorder struct {
	mu    sync.Mutex
	calls []string
}

// record appends label to the invocation sequence.
func (rec *m210Recorder) record(label string) {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	rec.calls = append(rec.calls, label)
}

// sequence returns a copy of the recorded invocation sequence.
func (rec *m210Recorder) sequence() []string {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return append([]string(nil), rec.calls...)
}

// reset clears the recorded sequence.
func (rec *m210Recorder) reset() {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	rec.calls = nil
}

// m210LogSink is a recording logr.LogSink so tests can assert the V(1)
// notices (§6.1.1 nil-hook rule) and the logr.Error line (§6.1.4 no-match
// rule) a Client emits. Client.logger is assigned directly: this M2-era
// helper predates SetLogger (landed in M3-04; same pattern as
// middleware_test.go midLogSink).
type m210LogSink struct {
	mu         sync.Mutex
	infoLevels []int
	errs       []error
}

// Init implements logr.LogSink.
func (s *m210LogSink) Init(logr.RuntimeInfo) {}

// Enabled implements logr.LogSink; every level is enabled so V(1)/V(2)
// guarded log lines are actually emitted and can be counted.
func (s *m210LogSink) Enabled(int) bool { return true }

// Info implements logr.LogSink and records the V-level of the call.
func (s *m210LogSink) Info(level int, _ string, _ ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.infoLevels = append(s.infoLevels, level)
}

// Error implements logr.LogSink and records the error of the call.
func (s *m210LogSink) Error(err error, _ string, _ ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errs = append(s.errs, err)
}

// WithValues implements logr.LogSink.
func (s *m210LogSink) WithValues(...any) logr.LogSink { return s }

// WithName implements logr.LogSink.
func (s *m210LogSink) WithName(string) logr.LogSink { return s }

// countInfoAtLevel returns how many Info calls were logged at the given
// V-level.
func (s *m210LogSink) countInfoAtLevel(level int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, l := range s.infoLevels {
		if l == level {
			n++
		}
	}
	return n
}

// countErrors returns how many Error calls were logged.
func (s *m210LogSink) countErrors() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.errs)
}

// m210ReleaseIdleConns sweeps the idle keep-alive connections of the GLOBAL
// http.DefaultTransport after the test, so the package-wide goleak guard
// (leak_test.go) stays green for stdlib clients and fallback-path transports.
// P2-11 note: resty New() clients pool on their OWN private transport clone —
// those pools are released by newTestClient's t.Cleanup(c.Close) / an explicit
// Close in the test body, not by this global sweep. Own-prefix helper per the
// M2-10 task card.
func m210ReleaseIdleConns(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		http.DefaultTransport.(*http.Transport).CloseIdleConnections()
	})
}

// m210BeforeOnlyPlugin implements exactly one small plugin interface
// (BeforeRequestPlugin, appendix B.9) for the single-interface probing case.
type m210BeforeOnlyPlugin struct{ rec *m210Recorder }

// OnBeforeRequest implements BeforeRequestPlugin.
func (p m210BeforeOnlyPlugin) OnBeforeRequest(_ context.Context, _ *Request) error {
	p.rec.record("plugin:before")
	return nil
}

// m210MultiPlugin implements five small plugin interfaces — every probed
// interface except BeforeRequestPlugin (appendix B.9): AfterResponsePlugin,
// ErrorPlugin, RetryConditionPlugin, RetryPlugin and RawRequestPlugin. It is
// NOT an aggregate Plugin (OnError alone would not complete it without
// OnBeforeRequest), so it proves Use probes each interface individually
// instead of requiring the aggregate.
type m210MultiPlugin struct{ rec *m210Recorder }

// OnAfterResponse implements AfterResponsePlugin.
func (p m210MultiPlugin) OnAfterResponse(_ context.Context, _ *Request, _ *Response) error {
	p.rec.record("plugin:after")
	return nil
}

// OnError implements ErrorPlugin.
func (p m210MultiPlugin) OnError(_ context.Context, _ *Request, _ *Response, _ error) {
	p.rec.record("plugin:error")
}

// ShouldRetry implements RetryConditionPlugin.
func (p m210MultiPlugin) ShouldRetry(_ context.Context, _ *Request, _ *Response, _ error) bool {
	p.rec.record("plugin:shouldRetry")
	return false
}

// OnRetry implements RetryPlugin.
func (p m210MultiPlugin) OnRetry(_ context.Context, _ *Request, _ *Response, _ error, _ int) {
	p.rec.record("plugin:retry")
}

// OnRequestBuilt implements RawRequestPlugin.
func (p m210MultiPlugin) OnRequestBuilt(_ context.Context, _ *http.Request) error {
	p.rec.record("plugin:built")
	return nil
}

// m210AggregatePlugin implements the aggregate Plugin interface
// (BeforeRequestPlugin + AfterResponsePlugin + ErrorPlugin, appendix B.9)
// for the T-23 equivalence case.
type m210AggregatePlugin struct{ rec *m210Recorder }

// OnBeforeRequest implements BeforeRequestPlugin.
func (p m210AggregatePlugin) OnBeforeRequest(_ context.Context, _ *Request) error {
	p.rec.record("plugin:before")
	return nil
}

// OnAfterResponse implements AfterResponsePlugin.
func (p m210AggregatePlugin) OnAfterResponse(_ context.Context, _ *Request, _ *Response) error {
	p.rec.record("plugin:after")
	return nil
}

// OnError implements ErrorPlugin.
func (p m210AggregatePlugin) OnError(_ context.Context, _ *Request, _ *Response, _ error) {
	p.rec.record("plugin:error")
}

// Compile-time evidence for the plugin fixtures: the single-interface type
// satisfies exactly its small interface, and the aggregate type satisfies
// the aggregate Plugin interface (appendix B.9).
var (
	_ BeforeRequestPlugin = m210BeforeOnlyPlugin{}
	_ Plugin              = m210AggregatePlugin{}
)

// m210AssertClientInfos asserts that one snapshot registry holds exactly
// wantLen entries with ascending Index and Level "client" (13-obs §5.2:
// HookInfo{Index, Level}; hook spec §6.1.2: the snapshot mirrors the
// Client-level registrations).
func m210AssertClientInfos(t *testing.T, infos []HookInfo, wantLen int) {
	t.Helper()
	require.Len(t, infos, wantLen)
	for i, info := range infos {
		assert.Equal(t, i, info.Index, "Index MUST be the position in the registration slice")
		assert.Equal(t, "client", info.Level, "Hooks() only reports Client-level registries")
	}
}

// TestHookRegistration_ClientMethodsReturnReceiver asserts the chaining rule
// of hook spec §6.1.1: every Client-level registration method returns the
// receiver, so registrations compose in one fluent expression (11-api §2.3).
func TestHookRegistration_ClientMethodsReturnReceiver(t *testing.T) {
	c := New()
	rec := &m210Recorder{}
	plugin := m210AggregatePlugin{rec: rec}

	assert.Same(t, c, c.OnBeforeRequest(func(context.Context, *Request) error { return nil }))
	assert.Same(t, c, c.OnRequestBuilt(func(context.Context, *http.Request) error { return nil }))
	assert.Same(t, c, c.OnAfterResponse(func(context.Context, *Request, *Response) error { return nil }))
	assert.Same(t, c, c.OnAfterDecode(func(context.Context, *Request, *Response, any, error) {}))
	assert.Same(t, c, c.OnError(func(context.Context, *Request, *Response, error) {}))
	assert.Same(t, c, c.AddRetryCondition(func(context.Context, *Request, *Response, error) bool { return false }))
	assert.Same(t, c, c.OnRetry(func(context.Context, *Request, *Response, error, int) {}))
	assert.Same(t, c, c.OnPanic(func(context.Context, *Request, any) {}))
	assert.Same(t, c, c.Use(plugin))
}

// TestHookRegistration_SameHookPointAppends asserts the append semantics of
// hook spec §6.1.1 / goal G4: registering the same hook point several times
// appends (slice-style multi-registration) and never overwrites a previous
// registration — every registered hook is present in the snapshot and fires
// end to end.
func TestHookRegistration_SameHookPointAppends(t *testing.T) {
	rec := &m210Recorder{}
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	m210ReleaseIdleConns(t)

	c.OnBeforeRequest(func(context.Context, *Request) error { rec.record("h1"); return nil }).
		OnBeforeRequest(func(context.Context, *Request) error { rec.record("h2"); return nil }).
		OnBeforeRequest(func(context.Context, *Request) error { rec.record("h3"); return nil }).
		OnAfterResponse(func(context.Context, *Request, *Response) error { rec.record("a1"); return nil }).
		OnAfterResponse(func(context.Context, *Request, *Response) error { rec.record("a2"); return nil })

	snap := c.Hooks()
	m210AssertClientInfos(t, snap.BeforeRequest, 3)
	m210AssertClientInfos(t, snap.AfterResponse, 2)

	_, err := c.R().Get("/")
	require.NoError(t, err)

	// All three HK-001 registrations took effect (append, not replace).
	assert.ElementsMatch(t, []string{"h1", "h2", "h3", "a1", "a2"}, rec.sequence())
}

// TestHookRegistration_ClientLevelStackOrder asserts the stacking order of
// hook spec §6.3.1: multiple Client-level HK-001 registrations stack in
// registration order and dispatch forward (C1, C2, C3).
func TestHookRegistration_ClientLevelStackOrder(t *testing.T) {
	rec := &m210Recorder{}
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	m210ReleaseIdleConns(t)

	c.OnBeforeRequest(func(context.Context, *Request) error { rec.record("C1"); return nil }).
		OnBeforeRequest(func(context.Context, *Request) error { rec.record("C2"); return nil }).
		OnBeforeRequest(func(context.Context, *Request) error { rec.record("C3"); return nil })

	_, err := c.R().Get("/")
	require.NoError(t, err)

	assert.Equal(t, []string{"C1", "C2", "C3"}, rec.sequence(),
		"Client-level HK-001 hooks MUST stack and run in registration order (§6.3.1)")
}

// TestNilHookIgnored is T-18 (hook spec §6.1.1): a nil hook passed to any
// Client-level registration method is ignored — the registry length is
// unchanged, exactly one V(1) log line is emitted and the call never panics.
func TestNilHookIgnored(t *testing.T) {
	tests := []struct {
		name        string
		registerNil func(c *Client) *Client
		registerOne func(c *Client) *Client
		snapshotLen func(s HookSnapshot) int
	}{
		{
			name:        "OnBeforeRequest",
			registerNil: func(c *Client) *Client { return c.OnBeforeRequest(nil) },
			registerOne: func(c *Client) *Client {
				return c.OnBeforeRequest(func(context.Context, *Request) error { return nil })
			},
			snapshotLen: func(s HookSnapshot) int { return len(s.BeforeRequest) },
		},
		{
			name:        "OnRequestBuilt",
			registerNil: func(c *Client) *Client { return c.OnRequestBuilt(nil) },
			registerOne: func(c *Client) *Client {
				return c.OnRequestBuilt(func(context.Context, *http.Request) error { return nil })
			},
			snapshotLen: func(s HookSnapshot) int { return len(s.RequestBuilt) },
		},
		{
			name:        "OnAfterResponse",
			registerNil: func(c *Client) *Client { return c.OnAfterResponse(nil) },
			registerOne: func(c *Client) *Client {
				return c.OnAfterResponse(func(context.Context, *Request, *Response) error { return nil })
			},
			snapshotLen: func(s HookSnapshot) int { return len(s.AfterResponse) },
		},
		{
			name:        "OnAfterDecode",
			registerNil: func(c *Client) *Client { return c.OnAfterDecode(nil) },
			registerOne: func(c *Client) *Client {
				return c.OnAfterDecode(func(context.Context, *Request, *Response, any, error) {})
			},
			snapshotLen: func(s HookSnapshot) int { return len(s.AfterDecode) },
		},
		{
			name:        "OnError",
			registerNil: func(c *Client) *Client { return c.OnError(nil) },
			registerOne: func(c *Client) *Client { return c.OnError(func(context.Context, *Request, *Response, error) {}) },
			snapshotLen: func(s HookSnapshot) int { return len(s.OnError) },
		},
		{
			name:        "AddRetryCondition",
			registerNil: func(c *Client) *Client { return c.AddRetryCondition(nil) },
			registerOne: func(c *Client) *Client {
				return c.AddRetryCondition(func(context.Context, *Request, *Response, error) bool { return false })
			},
			snapshotLen: func(s HookSnapshot) int { return len(s.RetryCondition) },
		},
		{
			name:        "OnRetry",
			registerNil: func(c *Client) *Client { return c.OnRetry(nil) },
			registerOne: func(c *Client) *Client { return c.OnRetry(func(context.Context, *Request, *Response, error, int) {}) },
			snapshotLen: func(s HookSnapshot) int { return len(s.OnRetry) },
		},
		{
			name:        "OnPanic",
			registerNil: func(c *Client) *Client { return c.OnPanic(nil) },
			registerOne: func(c *Client) *Client { return c.OnPanic(func(context.Context, *Request, any) {}) },
			snapshotLen: func(s HookSnapshot) int { return len(s.OnPanic) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := &m210LogSink{}
			c := New()
			c.logger = logr.New(sink)

			// One valid registration first, so "slice length unchanged" is
			// observable as 1 -> 1 (T-18).
			require.Same(t, c, tt.registerOne(c))
			require.Equal(t, 1, tt.snapshotLen(c.Hooks()))

			var ret *Client
			require.NotPanics(t, func() { ret = tt.registerNil(c) },
				"a nil hook MUST NOT panic (§6.1.1)")
			assert.Same(t, c, ret, "a nil registration still returns the receiver for chaining")

			assert.Equal(t, 1, tt.snapshotLen(c.Hooks()),
				"a nil hook MUST be ignored: the registry length is unchanged (§6.1.1)")
			assert.Equal(t, 1, sink.countInfoAtLevel(1),
				"exactly one V(1) log line MUST report the ignored nil hook (§6.1.1)")
			assert.Zero(t, sink.countErrors(), "an ignored nil hook is not an error condition")
		})
	}
}

// TestUse_NilIgnored asserts the nil rule of hook spec §6.1.4: Use(nil) is
// ignored with a V(1) log line — no panic, no error recorded, no hook added.
func TestUse_NilIgnored(t *testing.T) {
	sink := &m210LogSink{}
	c := New()
	c.logger = logr.New(sink)

	var ret *Client
	require.NotPanics(t, func() { ret = c.Use(nil) })
	assert.Same(t, c, ret)

	assert.Equal(t, 1, sink.countInfoAtLevel(1), "Use(nil) MUST be ignored with a V(1) log (§6.1.4)")
	assert.Zero(t, sink.countErrors(), "Use(nil) is not a misconfiguration: no error MUST be logged")

	snap := c.Hooks()
	m210AssertClientInfos(t, snap.BeforeRequest, 0)
	m210AssertClientInfos(t, snap.AfterResponse, 0)
	m210AssertClientInfos(t, snap.OnError, 0)

	// No deferred configuration error was recorded: Build reports none.
	require.NoError(t, c.Build())
}

// TestUse_SingleInterfacePlugin asserts the probing rule of hook spec
// §6.1.4: Use detects via type assertion which single small plugin interface
// the argument implements (appendix B.9) and registers exactly the matching
// hook — nothing else.
func TestUse_SingleInterfacePlugin(t *testing.T) {
	rec := &m210Recorder{}
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	m210ReleaseIdleConns(t)

	c.Use(m210BeforeOnlyPlugin{rec: rec})

	snap := c.Hooks()
	m210AssertClientInfos(t, snap.BeforeRequest, 1)
	m210AssertClientInfos(t, snap.RequestBuilt, 0)
	m210AssertClientInfos(t, snap.AfterResponse, 0)
	m210AssertClientInfos(t, snap.AfterDecode, 0)
	m210AssertClientInfos(t, snap.OnError, 0)
	m210AssertClientInfos(t, snap.RetryCondition, 0)
	m210AssertClientInfos(t, snap.OnRetry, 0)
	m210AssertClientInfos(t, snap.OnPanic, 0)

	_, err := c.R().Get("/")
	require.NoError(t, err)
	assert.Equal(t, []string{"plugin:before"}, rec.sequence(),
		"the single probed interface MUST be wired to its hook point")
}

// TestUse_MultiInterfacePlugin asserts the probing rule of hook spec §6.1.4
// for a type implementing several small interfaces (appendix B.9): every
// implemented interface is detected and registered individually, and the one
// interface it does NOT implement (BeforeRequestPlugin) stays unregistered.
func TestUse_MultiInterfacePlugin(t *testing.T) {
	rec := &m210Recorder{}
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newTestClient(t, srv)
	m210ReleaseIdleConns(t)

	c.Use(m210MultiPlugin{rec: rec})

	snap := c.Hooks()
	m210AssertClientInfos(t, snap.BeforeRequest, 0) // not implemented -> not registered
	m210AssertClientInfos(t, snap.RequestBuilt, 1)  // RawRequestPlugin
	m210AssertClientInfos(t, snap.AfterResponse, 1) // AfterResponsePlugin
	m210AssertClientInfos(t, snap.OnError, 1)       // ErrorPlugin
	m210AssertClientInfos(t, snap.RetryCondition, 1)
	m210AssertClientInfos(t, snap.OnRetry, 1)
	m210AssertClientInfos(t, snap.OnPanic, 0) // no small interface maps to HK-006

	_, err := c.R().Get("/")
	require.NoError(t, err)
	// The registered hooks are actually wired (firing observed end to end);
	// the exact dispatch timing of HK-004/HK-005 is M2-09 engine territory.
	assert.Contains(t, rec.sequence(), "plugin:built")
	assert.Contains(t, rec.sequence(), "plugin:after")
	assert.NotContains(t, rec.sequence(), "plugin:before")
}

// TestPlugin_EquivalentToIndividualRegistration is T-23 (hook spec §6.1.4):
// Use(p) for an aggregate Plugin is pure syntactic sugar — the registration
// state and the runtime execution order/effects MUST be exactly the same as
// registering p's three methods individually.
func TestPlugin_EquivalentToIndividualRegistration(t *testing.T) {
	rec := &m210Recorder{}
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	m210ReleaseIdleConns(t)

	plugin := m210AggregatePlugin{rec: rec}

	clientUse := newTestClient(t, srv).SetErrorOnNon2xx(true).Use(plugin)
	clientIndividual := newTestClient(t, srv).SetErrorOnNon2xx(true).
		OnBeforeRequest(plugin.OnBeforeRequest).
		OnAfterResponse(plugin.OnAfterResponse).
		OnError(plugin.OnError)

	// The registration state is identical (§6.1.4 compile-equivalence).
	assert.Equal(t, clientUse.Hooks(), clientIndividual.Hooks(),
		"Use(p) MUST register exactly the same hooks as the three individual registrations")

	// Run the same failing scenario through both clients and compare the
	// observed execution order and effects (§6.1.4: "执行序与效果完全一致").
	respUse, errUse := clientUse.R().Get("/")
	seqUse := rec.sequence()

	rec.reset()

	respInd, errInd := clientIndividual.R().Get("/")
	seqIndividual := rec.sequence()

	assert.Equal(t, seqUse, seqIndividual, "execution order MUST be identical")
	assert.ElementsMatch(t, []string{"plugin:before", "plugin:after", "plugin:error"}, seqUse,
		"all three aggregated hooks MUST fire on a failing request")

	require.Error(t, errUse, "errorOnNon2xx: the 500 is an error")
	require.Error(t, errInd)
	assert.Equal(t, errUse == nil, errInd == nil, "effects MUST be identical")
	require.NotNil(t, respUse)
	require.NotNil(t, respInd)
	assert.Equal(t, respUse.StatusCode(), respInd.StatusCode())
}

// TestPlugin_NoMatchingInterface is T-24 (hook spec §6.1.4): Use with an
// argument implementing no known plugin interface MUST record the failure on
// the deferred client error channel (c.err — sticky: Build and every later
// execution return it) and log it via logr.Error; it MUST NOT panic and MUST
// NOT add any hook.
func TestPlugin_NoMatchingInterface(t *testing.T) {
	sink := &m210LogSink{}
	c := New()
	c.logger = logr.New(sink)

	var ret *Client
	require.NotPanics(t, func() { ret = c.Use(struct{}{}) },
		"a plugin without any known interface MUST NOT panic (§6.1.4)")
	assert.Same(t, c, ret, "Use still returns the receiver for chaining")

	assert.Equal(t, 1, sink.countErrors(), "the rejection MUST be logged via logr.Error (§6.1.4)")

	snap := c.Hooks()
	m210AssertClientInfos(t, snap.BeforeRequest, 0)
	m210AssertClientInfos(t, snap.RequestBuilt, 0)
	m210AssertClientInfos(t, snap.AfterResponse, 0)
	m210AssertClientInfos(t, snap.AfterDecode, 0)
	m210AssertClientInfos(t, snap.OnError, 0)
	m210AssertClientInfos(t, snap.RetryCondition, 0)
	m210AssertClientInfos(t, snap.OnRetry, 0)
	m210AssertClientInfos(t, snap.OnPanic, 0)
	m210AssertClientInfos(t, snap.Transport, 0)

	// c.err stickiness: the recorded error surfaces from Build and from
	// every execution until a new Client is derived via Clone (§6.1.3,
	// §6.4.4); the request is never dispatched.
	srv := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	buildErr := c.Build()
	require.Error(t, buildErr, "Build MUST return the recorded deferred configuration error")

	_, err1 := c.R().Get(srv.URL)
	require.Error(t, err1, "the next execution MUST return the recorded error (§6.1.3)")
	assert.ErrorIs(t, err1, buildErr, "the execution surfaces the recorded configuration error")

	_, err2 := c.R().Get(srv.URL)
	require.Error(t, err2, "the recorded error is sticky: it survives across executions (§6.4.4)")

	// A Use call after the Build freeze is a silent no-op (D-27, hook spec
	// §6.1.3 v1 convention: post-Build registrations do not take effect and
	// do NOT record c.err — only the HK-007 exception routes through that
	// channel): the argument is not probed, no second rejection is logged,
	// and the sticky error state is unchanged.
	require.NotPanics(t, func() { c.Use(struct{}{}) })
	assert.Equal(t, 1, sink.countErrors(), "a post-Build Use is a no-op: no new rejection is logged (D-27)")
	_, err3 := c.R().Get(srv.URL)
	require.Error(t, err3, "the client stays in the rejected state")
}

// ---------------------------------------------------------------------------
// M3-G coverage wave (cov* prefix): the frozen post-Build no-op arm of every
// registration method (hook spec §6.1.3 v1 convention, D-27) and the Use
// V(2) plugin-identity block (§6.2, appendix B.9).
// ---------------------------------------------------------------------------

// cov-wave typed no-op hooks (own prefix; mirror the hook9Noop* family of
// hook_engine_test.go so this file borrows no foreign-prefixed helpers).
func covNoopRequestHook(context.Context, *Request) error         { return nil }
func covNoopRawRequestHook(context.Context, *http.Request) error { return nil }
func covNoopResponseHook(context.Context, *Request, *Response) error {
	return nil
}
func covNoopAfterDecodeHook(context.Context, *Request, *Response, any, error) {}
func covNoopErrorHook(context.Context, *Request, *Response, error)            {}
func covNoopRetryHook(context.Context, *Request, *Response, error, int)       {}
func covNoopPanicHook(context.Context, *Request, any)                         {}
func covNoopRetryCondition(context.Context, *Request, *Response, error) bool  { return false }

// covIdentityPlugin is a BeforeRequestPlugin that also implements the
// optional Namer and Versioner identity interfaces (hook spec §6.2, B.9).
type covIdentityPlugin struct{}

// OnBeforeRequest implements BeforeRequestPlugin.
func (covIdentityPlugin) OnBeforeRequest(context.Context, *Request) error { return nil }

// Name implements Namer.
func (covIdentityPlugin) Name() string { return "cov-plugin" }

// Version implements Versioner.
func (covIdentityPlugin) Version() string { return "v9.9.9" }

// TestCovHookRegistration_AfterBuild_NoOp covers the post-Build frozen arm
// of all nine Client-level registration methods (client_hook.go
// OnBeforeRequest/OnRequestBuilt/OnAfterResponse/OnError/AddRetryCondition/
// OnRetry/OnPanic/OnAfterDecode/Use): after Build() every registration is a
// silent no-op — each method still returns the receiver, the registries keep
// their pre-Build length and NO deferred error is recorded (D-27; only the
// HK-007 WrapTransport exception routes through c.err).
func TestCovHookRegistration_AfterBuild_NoOp(t *testing.T) {
	c := New()
	require.NoError(t, c.Build())

	registrations := []struct {
		name string
		call func() *Client
	}{
		{"OnBeforeRequest", func() *Client { return c.OnBeforeRequest(covNoopRequestHook) }},
		{"OnRequestBuilt", func() *Client { return c.OnRequestBuilt(covNoopRawRequestHook) }},
		{"OnAfterResponse", func() *Client { return c.OnAfterResponse(covNoopResponseHook) }},
		{"OnError", func() *Client { return c.OnError(covNoopErrorHook) }},
		{"AddRetryCondition", func() *Client { return c.AddRetryCondition(covNoopRetryCondition) }},
		{"OnRetry", func() *Client { return c.OnRetry(covNoopRetryHook) }},
		{"OnPanic", func() *Client { return c.OnPanic(covNoopPanicHook) }},
		{"OnAfterDecode", func() *Client { return c.OnAfterDecode(covNoopAfterDecodeHook) }},
		{"Use", func() *Client { return c.Use(covIdentityPlugin{}) }},
	}
	for _, reg := range registrations {
		assert.Same(t, c, reg.call(), "%s MUST keep returning the receiver after Build", reg.name)
	}

	snap := c.Hooks()
	m210AssertClientInfos(t, snap.BeforeRequest, 0)
	m210AssertClientInfos(t, snap.RequestBuilt, 0)
	m210AssertClientInfos(t, snap.AfterResponse, 0)
	m210AssertClientInfos(t, snap.OnError, 0)
	m210AssertClientInfos(t, snap.RetryCondition, 0)
	m210AssertClientInfos(t, snap.OnRetry, 0)
	m210AssertClientInfos(t, snap.OnPanic, 0)
	m210AssertClientInfos(t, snap.AfterDecode, 0)

	assert.NoError(t, c.Build(),
		"the frozen hook-registration no-op MUST NOT record a deferred error (D-27)")
}

// TestCovUse_PluginIdentityLogged covers the V(2) registration-identity
// block of client_hook.go Use (hook spec §6.2: a plugin implementing Namer
// and/or Versioner is announced with plugin_name/plugin_version at V(2),
// level check first per 13-obs §2.4).
func TestCovUse_PluginIdentityLogged(t *testing.T) {
	sink := &covLogSink{enabledFn: func(level int) bool { return level <= 2 }}
	c := New()
	c.SetLogger(logr.New(sink))

	assert.Same(t, c, c.Use(covIdentityPlugin{}), "Use MUST keep chaining")

	// The plugin's HK-001 method value registered...
	snap := c.Hooks()
	m210AssertClientInfos(t, snap.BeforeRequest, 1)

	// ...and the identity line fired at V(2) with both fields (§6.2).
	var found bool
	for _, e := range sink.infoEntries() {
		if e.msg != "resty: plugin registered" {
			continue
		}
		found = true
		assert.Equal(t, 2, e.level, "the identity line is a V(2) trace event (13-obs §2.2)")
		if v, ok := e.kvValue("plugin_name"); ok {
			assert.Equal(t, "cov-plugin", v)
		} else {
			t.Errorf("plugin_name MUST be present for a Namer plugin")
		}
		if v, ok := e.kvValue("plugin_version"); ok {
			assert.Equal(t, "v9.9.9", v)
		} else {
			t.Errorf("plugin_version MUST be present for a Versioner plugin")
		}
	}
	assert.True(t, found, "a Namer+Versioner plugin MUST be announced at V(2) (hook spec §6.2)")
}
