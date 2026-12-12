package resty

// Built-in backoff strategy tests (M2-13).
//
// Assertion SSOT: docs/design/15-integration-ecosystem.md §2.3 —
//   - FixedBackoff(interval) returns interval for every attempt;
//   - ExponentialBackoff(base, max) = min(base * 2^(attempt-1), max) with
//     the overflow guard "if d > max || d <= 0 { return max }";
//   - JitterBackoff(base, max, ratio) = min(base * 2^(attempt-1) *
//     rand[1/ratio, ratio], max) with the same guard;
//   - DefaultBackoff() == JitterBackoff(500ms, 30s, 3.0).
// attempt is 1-based; resp and err may both be nil (pure numeric strategies
// ignore them).
//
// Method (G-09): no clock mocking anywhere — the deterministic strategies
// are asserted by exact value, the randomized ones by statistical window
// assertions over >= 100 samples of the pure function (sampling is
// instantaneous; no sleeping). Window bounds are computed with the same
// float64 operations the §2.3 formulas prescribe, so the inclusive bounds
// are exact.
//
// Split: retry_test.go (M2-12) owns the loop-level backoff interplay
// (T-159 retryTimeout cap, ctx cancellation during the wait);
// retry_condition_test.go (same task) owns the setter-composition and
// Retry-After engine semantics. This file is the pure-function level only.

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rbSamples is the per-window sample count for the randomized strategies
// (task floor: >= 100; sampling a pure function is instantaneous).
const rbSamples = 500

// errRBBoom is a non-nil error passed to backoff funcs that MUST ignore it.
var errRBBoom = errors.New("rb: boom")

// rbExp is the §2.3 exponential midpoint base * 2^(attempt-1) in float64
// nanoseconds — the same expression both randomized formulas scale.
func rbExp(base time.Duration, attempt int) float64 {
	return float64(base) * math.Pow(2, float64(attempt-1))
}

// rbJitterBounds returns the inclusive [exp/ratio, exp*ratio] sample window
// of JitterBackoff for one attempt, computed with the exact §2.3 float
// operations: jitter = exp * (1.0/ratio + rand.Float64()*(ratio-1.0/ratio))
// with rand.Float64() in [0,1), so the coefficient spans [1/ratio, ratio)
// and truncation keeps every sample inside the inclusive bounds.
func rbJitterBounds(base time.Duration, attempt int, ratio float64) (lo, hi time.Duration) {
	exp := rbExp(base, attempt)
	return time.Duration(exp * (1.0 / ratio)), time.Duration(exp * ratio)
}

// rbCollect draws n samples from fn for one attempt.
func rbCollect(fn BackoffFunc, attempt, n int) []time.Duration {
	out := make([]time.Duration, n)
	for i := range out {
		out[i] = fn(attempt, nil, nil)
	}
	return out
}

// TestFixedBackoff_ReturnsConstantInterval pins the §2.3 fixed strategy:
// every attempt yields exactly the configured interval, independent of the
// attempt number and of the resp/err inputs (both may be nil; a non-nil err
// MUST be ignored as well).
func TestFixedBackoff_ReturnsConstantInterval(t *testing.T) {
	f := FixedBackoff(7 * time.Millisecond)
	for _, attempt := range []int{1, 2, 3, 10, 100} {
		assert.Equal(t, 7*time.Millisecond, f(attempt, nil, nil), "attempt %d", attempt)
	}
	assert.Equal(t, 7*time.Millisecond, f(3, nil, errRBBoom), "inputs are ignored")

	assert.Equal(t, 250*time.Millisecond, FixedBackoff(250*time.Millisecond)(1, nil, nil))
	assert.Zero(t, FixedBackoff(0)(1, nil, nil), "a zero interval is returned verbatim")
}

// TestExponentialBackoff_FormulaAndMaxCap pins the §2.3 formula
// min(base * 2^(attempt-1), max) by exact value on powers of two (no float
// rounding): growth 100/200/400/800/1600ms and the cap at max=2s.
func TestExponentialBackoff_FormulaAndMaxCap(t *testing.T) {
	f := ExponentialBackoff(100*time.Millisecond, 2*time.Second)
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{1, 100 * time.Millisecond},
		{2, 200 * time.Millisecond},
		{3, 400 * time.Millisecond},
		{4, 800 * time.Millisecond},
		{5, 1600 * time.Millisecond},
		{6, 2 * time.Second}, // 3.2s > max → capped
		{7, 2 * time.Second},
		{10, 2 * time.Second},
	}
	for _, tc := range tests {
		assert.Equal(t, tc.want, f(tc.attempt, nil, nil), "attempt %d", tc.attempt)
	}

	assert.Equal(t, time.Second, ExponentialBackoff(time.Second, 30*time.Second)(1, nil, nil),
		"attempt 1 yields exactly base")
}

// TestExponentialBackoff_OverflowGuard pins the §2.3 guard clause
// "if d > max || d <= 0 { return max }" for attempts whose 2^(attempt-1)
// factor overflows any representable duration: whatever the platform's
// out-of-range float→int conversion produces (negative or saturated), both
// guard arms MUST collapse the result to max.
func TestExponentialBackoff_OverflowGuard(t *testing.T) {
	f := ExponentialBackoff(100*time.Millisecond, 2*time.Second)
	for _, attempt := range []int{64, 200, 1000} {
		assert.Equal(t, 2*time.Second, f(attempt, nil, nil), "attempt %d overflows into the guard", attempt)
	}

	huge := ExponentialBackoff(time.Duration(math.MaxInt64), time.Second)
	assert.Equal(t, time.Second, huge(1, nil, nil), "an out-of-range base collapses to max as well")
}

// TestJitterBackoff_SamplesWithinRatioInterval pins the §2.3 jitter window
// [exp/ratio, exp*ratio] around exp = base * 2^(attempt-1) statistically:
// every one of rbSamples draws MUST land inside the inclusive window, and
// the spread MUST straddle exp (samples both below and above), proving the
// randomization is live with ratio=3.0. Pure-function sampling; no sleeps.
func TestJitterBackoff_SamplesWithinRatioInterval(t *testing.T) {
	const (
		base  = 10 * time.Millisecond
		maxD  = 10 * time.Second
		ratio = 3.0
	)
	f := JitterBackoff(base, maxD, ratio)

	for _, attempt := range []int{1, 2, 3} {
		lo, hi := rbJitterBounds(base, attempt, ratio)
		exp := time.Duration(rbExp(base, attempt))
		require.Less(t, hi, maxD, "attempt %d: the raw window stays below max, so no sample may be capped", attempt)

		samples := rbCollect(f, attempt, rbSamples)
		var minS, maxS = samples[0], samples[0]
		for i, d := range samples {
			assert.GreaterOrEqual(t, d, lo, "attempt %d sample %d below exp/ratio", attempt, i)
			assert.LessOrEqual(t, d, hi, "attempt %d sample %d above exp*ratio", attempt, i)
			if d < minS {
				minS = d
			}
			if d > maxS {
				maxS = d
			}
		}
		assert.Less(t, minS, exp, "attempt %d: jitter MUST produce samples below exp (ratio > 1)", attempt)
		assert.Greater(t, maxS, exp, "attempt %d: jitter MUST produce samples above exp", attempt)
	}
}

// TestJitterBackoff_MaxCap pins the §2.3 cap arm "if d > max … return max"
// for a window that straddles max: base=100ms attempt=3 → exp=400ms, raw
// window [133.3ms, 1200ms], max=250ms. Every sample MUST stay within
// [exp/ratio, max], the cap MUST be hit exactly (d == max), and uncapped
// jitter below the cap MUST also appear (2000 draws make both events
// overwhelming: P(miss cap) ≈ 0.11^2000, P(all capped) ≈ 0.89^2000).
func TestJitterBackoff_MaxCap(t *testing.T) {
	const (
		base  = 100 * time.Millisecond
		maxD  = 250 * time.Millisecond
		ratio = 3.0
	)
	f := JitterBackoff(base, maxD, ratio)

	lo, _ := rbJitterBounds(base, 3, ratio)
	samples := rbCollect(f, 3, 2000)

	capped, belowCap := 0, 0
	for i, d := range samples {
		assert.GreaterOrEqual(t, d, lo, "sample %d below the exp/ratio floor", i)
		assert.LessOrEqual(t, d, maxD, "sample %d above max: the cap arm MUST clamp", i)
		if d == maxD {
			capped++
		} else {
			belowCap++
		}
	}
	assert.Positive(t, capped, "samples whose raw jitter exceeds max MUST equal max exactly")
	assert.Positive(t, belowCap, "samples inside the raw window MUST keep their jittered value")
}

// TestJitterBackoff_OverflowGuard pins the §2.3 guard "… || d <= 0 { return
// max }" for the jitter formula: an exp term that overflows duration range
// (huge base times 2^63, or 2^199 → +Inf) MUST collapse to max regardless
// of the platform's out-of-range float→int conversion behavior.
func TestJitterBackoff_OverflowGuard(t *testing.T) {
	f := JitterBackoff(time.Hour, time.Second, 3.0)
	for _, attempt := range []int{64, 200} {
		assert.Equal(t, time.Second, f(attempt, nil, nil), "attempt %d overflows into the guard", attempt)
	}
}

// TestDefaultBackoff_MatchesJitterParams pins DefaultBackoff() ==
// JitterBackoff(500ms, 30s, 3.0) (§2.3, aligned with retry.NewConfig
// defaults) statistically at fixed attempts, without mocking the clock:
//   - attempt 1: exp=500ms → every sample inside [166.6ms, 1500ms] with a
//     live spread across exp pins base=500ms and ratio=3.0;
//   - attempt 7: exp=32s → raw window [10.67s, 96s] capped at 30s: every
//     sample inside [10.67s, 30s], the cap MUST be hit exactly and uncapped
//     samples MUST exist, pinning max=30s (500 draws: P(all capped) ≈
//     0.77^500 ≈ 1e-57, P(none capped) ≈ 0.23^500 ≈ 0).
func TestDefaultBackoff_MatchesJitterParams(t *testing.T) {
	f := DefaultBackoff()

	t.Run("attempt_1_window_500ms_base", func(t *testing.T) {
		const base = 500 * time.Millisecond
		lo, hi := rbJitterBounds(base, 1, 3.0)
		exp := time.Duration(rbExp(base, 1))

		samples := rbCollect(f, 1, rbSamples)
		var minS, maxS = samples[0], samples[0]
		for i, d := range samples {
			assert.GreaterOrEqual(t, d, lo, "sample %d below 500ms/3", i)
			assert.LessOrEqual(t, d, hi, "sample %d above 500ms*3", i)
			if d < minS {
				minS = d
			}
			if d > maxS {
				maxS = d
			}
		}
		assert.Less(t, minS, exp, "live jitter below exp")
		assert.Greater(t, maxS, exp, "live jitter above exp")
	})

	t.Run("attempt_7_cap_30s", func(t *testing.T) {
		const base = 500 * time.Millisecond
		const maxD = 30 * time.Second
		lo, _ := rbJitterBounds(base, 7, 3.0)

		samples := rbCollect(f, 7, rbSamples)
		capped, belowCap := 0, 0
		for i, d := range samples {
			assert.GreaterOrEqual(t, d, lo, "sample %d below the 32s/3 floor", i)
			assert.LessOrEqual(t, d, maxD, "sample %d above the 30s cap", i)
			if d == maxD {
				capped++
			} else {
				belowCap++
			}
		}
		assert.Positive(t, capped, "the 30s cap MUST clamp samples whose raw jitter exceeds it")
		assert.Positive(t, belowCap, "uncapped samples MUST keep their jittered value")
	})
}
