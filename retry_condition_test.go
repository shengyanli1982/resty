package resty

// HK-004 RetryCondition evaluation and Retry-After / backoff configuration
// tests (M2-13).
//
// Assertion SSOT:
//   - docs/design/11-api-design.md §5 HK-004 (OR reduction, exhaustive
//     escape switch, "resp 与 err 至少一个非 nil", pure-decision contract)
//   - hook spec §3.1.1 (strategy early-exit), §4.3.2 (nil input matrix,
//     T-34), §6.3.1 (HK-004 registration order), §6.3.2 (client/request
//     merge order [builtin]++[client]++[request]), §6.4.2a
//     (SetRetryConditionExhaustive)
//   - docs/design/15-integration-ecosystem.md §2.2/§2.3 (Retry-After
//     priority rule: engine MUST wait max(Retry-After, BackoffFunc value);
//     SetRetryWaitTime = init-delay base, SetRetryMaxWaitTime = cap,
//     jitter ratio 3.0), §2.5 (composition example)
//   - docs/design/04-feature-convergence.md F12 (Retry-After: seconds and
//     HTTP-date formats only, parse failure silently falls back to the
//     built-in backoff)
//
// Split with the other retry test files: hook_test.go (M2-09) owns the OR
// semantics base case (T-07), the default-mode early-exit counters (T-08),
// the RetryCount cap (T-09), the HK-005 attempt sequence (T-10) and the
// panic-treated-as-false case (T-14); retry_test.go / retry_body_test.go
// (M2-12) own the loop-level cases T-68~T-73, T-139~T-146 and the timeout
// cascades T-158/T-159; request_hook_test.go (M2-10) owns the
// request-level-only registration smoke case. This file covers the
// exhaustive-mode escape switch, the client+request merged evaluation
// order, T-34, the Retry-After parsing/composition semantics and the
// SetRetryWaitTime/SetRetryMaxWaitTime/SetBackoffFunc last-setter-wins
// composition (15-eco §2.5).
//
// Backoff note: network cases install FixedBackoff(time.Millisecond) — or
// deliberately small wait times — so the real backoff waits stay minimal
// while remaining real sleeps (14-testing §4.3). Hook counters touched only
// from hook bodies are plain values: the engine dispatches the hooks of one
// request serially on the caller's goroutine (hook spec §5.1.1), and Get()
// joining that goroutine establishes the happens-before for the assertions.

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// errRCTransportBoom is the sentinel transport failure for the T-34
// network-error path.
var errRCTransportBoom = errors.New("rc: transport boom")

// rcFault503RetryAfter programs one faultServer call as a 503 carrying the
// given Retry-After header value (14-testing §4.2 fault injection).
func rcFault503RetryAfter(value string) faultFunc {
	return func(w http.ResponseWriter, _ *http.Request) bool {
		w.Header().Set("Retry-After", value)
		w.WriteHeader(http.StatusServiceUnavailable)
		return true
	}
}

// rcFault503RetryAfterDate programs one faultServer call as a 503 whose
// Retry-After is an HTTP-date the given delta into the future, formatted at
// response time (RFC 9110 second granularity).
func rcFault503RetryAfterDate(delta time.Duration) faultFunc {
	return func(w http.ResponseWriter, _ *http.Request) bool {
		w.Header().Set("Retry-After", time.Now().UTC().Add(delta).Format(http.TimeFormat))
		w.WriteHeader(http.StatusServiceUnavailable)
		return true
	}
}

// TestRetryCondition_ExhaustiveMode_DisablesEarlyExit covers the
// SetRetryConditionExhaustive(true) escape switch (hook spec §6.4.2a,
// §3.1.1 strategy, §6.3.1 HK-004): with exhaustive evaluation the engine
// MUST run every registered condition even after one returned true, then OR
// the results. The call counters contrast with T-08 (hook_test.go), where
// the default early-exit mode leaves the predicates after the first true at
// zero. The 500-then-200 fault proves the OR aggregation still drives the
// retry, and HK-004 runs once per attempt (two rounds → two calls each).
func TestRetryCondition_ExhaustiveMode_DisablesEarlyExit(t *testing.T) {
	srv := newFaultServer(t, hook9Fault500)

	firstCalls, secondCalls, thirdCalls := 0, 0, 0
	c := newTestClient(t, srv.Server)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(1).
		SetRetryConditionExhaustive(true).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			firstCalls++
			return true // the first true MUST NOT stop the evaluation
		}).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			secondCalls++
			return false
		}).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			thirdCalls++
			return false
		})
	m210ReleaseIdleConns(t)

	resp, err := c.R().Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode(), "OR aggregation still retried the 500 into the 200")
	assert.Equal(t, 2, hook9Attempts(t, srv), "exactly two attempts (RetryCount=1)")

	assert.Equal(t, 2, firstCalls, "evaluated once per attempt")
	assert.Equal(t, 2, secondCalls, "exhaustive mode: conditions after the first true MUST still run")
	assert.Equal(t, 2, thirdCalls, "exhaustive mode: conditions after the first true MUST still run")
}

// TestRetryCondition_ClientRequestMergeOrder covers the segmented
// client+request composition and the registration order (hook spec §6.3.1
// "HK-004 注册正序", §6.3.2 merge order [builtin]++[client]++[request]):
// client-level conditions MUST be evaluated before request-level ones in
// registration order, and the OR reduction MUST span both segments — here
// the true that drives the retry comes from the request segment while both
// client conditions stay false. All user predicates run on both attempts
// (the only true is the last predicate, so even the default early-exit mode
// cannot skip anything before it).
func TestRetryCondition_ClientRequestMergeOrder(t *testing.T) {
	srv := newFaultServer(t, hook9Fault500)

	var hr hookRecorder
	c := newTestClient(t, srv.Server)
	c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
		SetRetryCount(1).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			hr.record(HookIDRetryCondition, "client", 0)
			return false
		}).
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			hr.record(HookIDRetryCondition, "client", 1)
			return false
		})
	m210ReleaseIdleConns(t)

	req := c.R().
		AddRetryCondition(func(context.Context, *Request, *Response, error) bool {
			hr.record(HookIDRetryCondition, "request", 0)
			return false
		}).
		AddRetryCondition(func(_ context.Context, _ *Request, resp *Response, _ error) bool {
			hr.record(HookIDRetryCondition, "request", 1)
			return resp != nil && resp.StatusCode() >= 500
		})

	resp, err := req.Get("/")
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, 2, hook9Attempts(t, srv), "the request-segment true drove the one retry")

	oneRound := []string{
		HookIDRetryCondition + "/client/0",
		HookIDRetryCondition + "/client/1",
		HookIDRetryCondition + "/request/0",
		HookIDRetryCondition + "/request/1",
	}
	assert.Equal(t, append(append([]string{}, oneRound...), oneRound...), hr.order(),
		"HK-004 evaluates [client...]++[request...] in registration order, once per attempt")
}

// TestRetryCondition_BothRespAndErrNeverNil is T-34 (hook spec §9.1,
// §4.3.2): walking every failure/success attempt outcome, HK-004 MUST never
// be invoked with both resp and err nil — "若两者皆 nil，说明是内部逻辑错误，
// MUST NOT 调用 HK-004". Paths: 200 success, 500, 429, a 500→200 retry walk
// (two evaluations) and a transport-level network error. Conditions never
// retry except the retry-walk case, so each evaluation is a distinct engine
// path; hook bodies only append to a plain slice (serial same-goroutine
// dispatch, hook spec §5.1.1).
func TestRetryCondition_BothRespAndErrNeverNil(t *testing.T) {
	tests := []struct {
		name string
		// transportError switches to the roundTripperFunc network-error
		// path (no server); otherwise status programs the single fault.
		transportError bool
		status         int
		retryOn500     bool
		wantObs        int // expected HK-004 evaluation count
	}{
		{name: "success_200", status: http.StatusOK, wantObs: 1},
		{name: "server_error_500", status: http.StatusInternalServerError, wantObs: 1},
		{name: "too_many_requests_429", status: http.StatusTooManyRequests, wantObs: 1},
		{name: "retry_walk_500_then_200", status: http.StatusInternalServerError, retryOn500: true, wantObs: 2},
		{name: "transport_error", transportError: true, wantObs: 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			type condObs struct {
				respNonNil bool
				errNonNil  bool
				status     int // recorded when resp != nil
			}
			var obs []condObs
			cond := func(_ context.Context, _ *Request, resp *Response, err error) bool {
				o := condObs{errNonNil: err != nil}
				if resp != nil {
					o.respNonNil = true
					o.status = resp.StatusCode()
				}
				obs = append(obs, o)
				return tc.retryOn500 && resp != nil && resp.StatusCode() == http.StatusInternalServerError
			}

			if tc.transportError {
				c := New()
				c.SetTransport(roundTripperFunc(func(*http.Request) (*http.Response, error) {
					return nil, errRCTransportBoom
				}))
				c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
					SetRetryCount(1).
					AddRetryCondition(cond)

				_, err := c.R().Get("http://127.0.0.1:1/boom")
				require.Error(t, err, "the transport failure MUST surface as the request error")
			} else {
				srv := newFaultServer(t, func(w http.ResponseWriter, _ *http.Request) bool {
					w.WriteHeader(tc.status)
					return true
				})
				c := newTestClient(t, srv.Server)
				c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
					SetRetryCount(1).
					AddRetryCondition(cond)
				m210ReleaseIdleConns(t)

				resp, err := c.R().Get("/")
				require.NoError(t, err, "without errorOnNon2xx a served response keeps err nil")
				require.NotNil(t, resp)
				assert.Equal(t, hook9Attempts(t, srv), len(obs), "HK-004 evaluates once per attempt")
			}

			require.Len(t, obs, tc.wantObs, "HK-004 MUST be invoked on this path (hook spec §4.1.1 触发点)")
			for i, o := range obs {
				assert.True(t, o.respNonNil || o.errNonNil,
					"T-34: evaluation %d invoked with both resp and err nil (§4.3.2)", i)
			}
			if !tc.transportError {
				assert.True(t, obs[0].respNonNil,
					"a served response path MUST hand HK-004 a non-nil resp (§4.3.2 'err 可能为 nil（有响应…）')")
			}
			t.Logf("%s observed shapes: %+v", tc.name, obs)
		})
	}
}

// TestParseRetryAfter_Formats is the unit-level Retry-After parsing contract
// (04-conv F12: "仅解析秒数与 HTTP-date 两种格式，解析失败静默回退到内建退避"):
// delay-seconds parse to the exact duration, a future HTTP-date parses to
// the remaining whole-second window, and anything else reports !ok so the
// engine silently falls back to the backoff value. The *Response values come
// from single-attempt real requests against programmable 503 faults.
func TestParseRetryAfter_Formats(t *testing.T) {
	tests := []struct {
		name string
		// fault builds the Retry-After-bearing 503 fault for the case.
		fault   func() faultFunc
		wantOK  bool
		want    time.Duration // exact value (delay-seconds cases)
		wantMin time.Duration // window bounds (HTTP-date case)
		wantMax time.Duration
	}{
		{
			name:   "delay_seconds",
			fault:  func() faultFunc { return rcFault503RetryAfter("5") },
			wantOK: true,
			want:   5 * time.Second,
		},
		{
			name:  "http_date_future",
			fault: func() faultFunc { return rcFault503RetryAfterDate(3 * time.Second) },
			// The date is second-granular and stamped at response time, so
			// the parsed remainder lands in (2s, 3s].
			wantOK:  true,
			wantMin: 2 * time.Second,
			wantMax: 3 * time.Second,
		},
		{
			name:   "invalid_text",
			fault:  func() faultFunc { return rcFault503RetryAfter("in-two-days") },
			wantOK: false,
		},
		{
			name:   "invalid_fractional_seconds",
			fault:  func() faultFunc { return rcFault503RetryAfter("12.5") },
			wantOK: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := newFaultServer(t, tc.fault())
			c := newTestClient(t, srv.Server) // no retry condition, no budget: one attempt
			m210ReleaseIdleConns(t)

			resp, err := c.R().Get("/")
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode())

			got, ok := parseRetryAfter(resp)
			assert.Equal(t, tc.wantOK, ok, "parse success flag")
			if !tc.wantOK {
				return
			}
			if tc.want != 0 {
				assert.Equal(t, tc.want, got)
				return
			}
			assert.GreaterOrEqual(t, got, tc.wantMin)
			assert.LessOrEqual(t, got, tc.wantMax)
		})
	}
}

// TestRetryAfter_EndToEnd_RespectsServerHint is the end-to-end face of the
// Retry-After priority rule (15-eco §2.3: "引擎 MUST 取 max(Retry-After,
// BackoffFunc 计算值) 作为实际等待时长"): a 503 hint of ~1-2 seconds MUST
// dominate the installed 1ms FixedBackoff, proven by the real elapsed time
// of the retry walk (14-testing §4.3 allows real minimal sleeps; the hint
// itself is the only long wait here). Both F12 formats drive one subtest
// each.
func TestRetryAfter_EndToEnd_RespectsServerHint(t *testing.T) {
	tests := []struct {
		name  string
		fault faultFunc
		// The seconds hint is exactly 1s; the HTTP-date hint is stamped
		// +2s at response time, leaving a remainder in (1s, 2s]. Either
		// way the engine cannot wait less than one second.
		minWait time.Duration
	}{
		{
			name:    "delay_seconds_beats_smaller_backoff",
			fault:   rcFault503RetryAfter("1"),
			minWait: time.Second,
		},
		{
			name:    "http_date_beats_smaller_backoff",
			fault:   rcFault503RetryAfterDate(2 * time.Second),
			minWait: time.Second,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := newFaultServer(t, tc.fault)
			c := newTestClient(t, srv.Server)
			c.SetBackoffFunc(FixedBackoff(time.Millisecond)).
				SetRetryCount(1).
				AddRetryCondition(hook9RetryOn5xx)
			m210ReleaseIdleConns(t)

			start := time.Now()
			resp, err := c.R().Get("/")
			elapsed := time.Since(start)

			require.NoError(t, err)
			require.NotNil(t, resp)
			assert.Equal(t, http.StatusOK, resp.StatusCode())
			assert.Equal(t, 2, hook9Attempts(t, srv), "one retry off the 503 hint")
			assert.GreaterOrEqual(t, elapsed, tc.minWait,
				"wait MUST be max(Retry-After, backoff) — the server hint dominates the 1ms FixedBackoff")
			assert.Less(t, elapsed, 5*time.Second, "sanity: a single hinted wait, no pathological stacking")
		})
	}
}

// TestRetryAfter_EndToEnd_InvalidFallsBackToBackoff is the end-to-end face
// of the F12 silent-fallback rule: an unparsable Retry-After MUST NOT fail
// the request and MUST NOT feed the wait — the engine falls back to the
// BackoffFunc value (the 30ms FixedBackoff is the observable floor, and the
// elapsed ceiling proves no multi-second hint was invented).
func TestRetryAfter_EndToEnd_InvalidFallsBackToBackoff(t *testing.T) {
	srv := newFaultServer(t, rcFault503RetryAfter("in-two-days"))
	c := newTestClient(t, srv.Server)
	c.SetBackoffFunc(FixedBackoff(30 * time.Millisecond)).
		SetRetryCount(1).
		AddRetryCondition(hook9RetryOn5xx)
	m210ReleaseIdleConns(t)

	start := time.Now()
	resp, err := c.R().Get("/")
	elapsed := time.Since(start)

	require.NoError(t, err, "the invalid hint MUST be swallowed silently (F12)")
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, 2, hook9Attempts(t, srv))
	assert.GreaterOrEqual(t, elapsed, 30*time.Millisecond, "the backoff value provided the wait")
	assert.Less(t, elapsed, time.Second, "no Retry-After-derived wait was applied")
}

// TestRetryWaitTime_SynthesizesJitterBackoff pins the setter composition
// (15-eco §2.2 WithInitDelay→SetRetryWaitTime "首次退避基准时长一致",
// WithJitter(3.0)→ratio, §2.5 example): without SetBackoffFunc the engine
// waits through JitterBackoff(retryWaitTime, retryMaxWaitTime, 3.0). With
// wait=30ms the attempt-1 jitter window is [10ms, 90ms] — the real elapsed
// time MUST respect the exp/ratio floor and MUST stay below the unconfigured
// DefaultBackoff floor (500ms/3 ≈ 166.7ms), which deterministically rules
// out the setters being ignored. Statistical window assertion per G-09; no
// clock mocking.
func TestRetryWaitTime_SynthesizesJitterBackoff(t *testing.T) {
	srv := newFaultServer(t, hook9Fault500)
	c := newTestClient(t, srv.Server)
	c.SetRetryWaitTime(30 * time.Millisecond).
		SetRetryMaxWaitTime(100 * time.Millisecond).
		SetRetryCount(1).
		AddRetryCondition(hook9RetryOn5xx)
	m210ReleaseIdleConns(t)

	start := time.Now()
	resp, err := c.R().Get("/")
	elapsed := time.Since(start)

	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, http.StatusOK, resp.StatusCode())
	assert.Equal(t, 2, hook9Attempts(t, srv))
	assert.GreaterOrEqual(t, elapsed, 10*time.Millisecond,
		"jitter floor = wait/3.0 = 10ms (15-eco §2.3 JitterBackoff formula)")
	assert.Less(t, elapsed, 160*time.Millisecond,
		"jitter ceiling = wait*3.0 = 90ms (+scheduler slack); DefaultBackoff's 166.7ms floor would prove the setters were ignored")
}

// TestBackoffConfig_LastSetterWins pins the composition/override order
// between SetBackoffFunc and SetRetryWaitTime/SetRetryMaxWaitTime (15-eco
// §2.5, task card): the last setter applied decides the effective backoff.
// The two directions are distinguished by real elapsed time — the composed
// jitter window of a 120ms/300ms wait time (floors 40ms/100ms) versus the
// ~1ms FixedBackoff — with margins that survive Windows scheduler slack.
func TestBackoffConfig_LastSetterWins(t *testing.T) {
	t.Run("wait_time_after_backoff_func_recomposes", func(t *testing.T) {
		srv := newFaultServer(t, hook9Fault500)
		c := newTestClient(t, srv.Server)
		c.SetBackoffFunc(FixedBackoff(time.Millisecond)) // set first…
		c.SetRetryWaitTime(120 * time.Millisecond).      // …then overridden by the wait-time composition
									SetRetryMaxWaitTime(400 * time.Millisecond).
									SetRetryCount(1).
									AddRetryCondition(hook9RetryOn5xx)
		m210ReleaseIdleConns(t)

		start := time.Now()
		resp, err := c.R().Get("/")
		elapsed := time.Since(start)

		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, http.StatusOK, resp.StatusCode())
		assert.Equal(t, 2, hook9Attempts(t, srv))
		assert.GreaterOrEqual(t, elapsed, 35*time.Millisecond,
			"the later SetRetryWaitTime MUST win: composed jitter floor = 120ms/3 = 40ms (5ms assertion margin)")
		assert.Less(t, elapsed, 600*time.Millisecond, "sanity: composed window capped by retryMaxWaitTime=400ms")
	})

	t.Run("backoff_func_after_wait_time_overrides", func(t *testing.T) {
		srv := newFaultServer(t, hook9Fault500)
		c := newTestClient(t, srv.Server)
		c.SetRetryWaitTime(300 * time.Millisecond). // set first…
								SetRetryMaxWaitTime(time.Second)
		c.SetBackoffFunc(FixedBackoff(time.Millisecond)) // …then overridden by the custom func
		c.SetRetryCount(1).AddRetryCondition(hook9RetryOn5xx)
		m210ReleaseIdleConns(t)

		start := time.Now()
		resp, err := c.R().Get("/")
		elapsed := time.Since(start)

		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, http.StatusOK, resp.StatusCode())
		assert.Equal(t, 2, hook9Attempts(t, srv))
		assert.GreaterOrEqual(t, elapsed, time.Millisecond, "the FixedBackoff(1ms) wait did happen")
		assert.Less(t, elapsed, 60*time.Millisecond,
			"the later SetBackoffFunc MUST win: the discarded 300ms wait-time composition would floor at 100ms")
	})
}
