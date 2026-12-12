// Package integration — retry semantic-alignment scenarios (M4-04).
//
// This file pins the semantic alignment between this repository's resty retry
// engine and github.com/shengyanli1982/retry v0.1.9 (pinned; the module proxy
// returns 404 for @v/list and @latest, so the version MUST NOT be bumped via
// `go get -u`/`@latest`). It covers the three alignment facets required by
// 15-integration-ecosystem.md §2.2/§2.3/§8.1 and 20-development-roadmap.md
// §6.1/§6.4:
//
//  1. Backoff-duration distribution alignment (statistical, NOT per-value).
//  2. attempt/count sequence alignment (both 1-based, sequence [1,2,3]).
//  3. Exhaustion behavior alignment (final error + attempt count).
//
// The retry library is a test-only import here; the core resty module keeps
// zero ecosystem dependencies (D-16 / 15-eco §1.2 principle I1). Everything
// runs fully offline: backoff timing needs no server, and the engine-driven
// scenarios use a closed loopback server (connection-refused) so no external
// network is touched (TP4 policy).
//
// # Measurement methodology (roadmap §6.4: distribution statistics, ±10%)
//
// Backoff distributions are sampled by invoking each library's exported
// backoff primitives directly — resty.JitterBackoff(...) and retry's
// retry.CombineBackoffs(retry.ExponentialBackoff, retry.RandomBackoff) with
// the engine's delay-index formula replicated verbatim from retry.go — so NO
// engine wait time is incurred. This lets the test use the REAL 500ms base
// (no proportional 50ms scaling) with a large sample (raSamples per attempt
// index) for tight mean/variance estimates and zero timing flakiness. The
// engine-driven scenarios (sequence, exhaustion, engine wiring) instead use a
// minimal fixed backoff (raFastBackoff) to stay fast and deterministic; they
// assert ordering/counts, not durations.
//
// # R6 API-drift findings (roadmap §6.4 / R6: library API is authoritative)
//
// The pinned v0.1.9 retry implementation drifts from the 15-eco design claims
// in two ways, both registered here rather than papered over:
//
//   - Attempt budget (15-eco §2.2 claims WithAttempts(n) ≡ SetRetryCount(n),
//     "n = max retries excluding the first"). Actual v0.1.9: WithAttempts(M)
//     runs M TOTAL executions (count includes the first), while resty
//     SetRetryCount(N) runs N+1 total (first + N retries). The correct
//     equal-execution mapping is therefore retryAttempts = restyRetryCount + 1.
//     TestRetryAlignExhaustion pins this mapping.
//   - Backoff model (15-eco §2.3 claims JitterBackoff is "semantically aligned"
//     with retry.CombineBackoffs(Exponential, Random)). Actual: resty applies a
//     MULTIPLICATIVE jitter to base*2^(k-1) (U[1/ratio, ratio]); retry applies
//     an ADDITIVE jitter to the exponent INDEX (delayIdx = count + U{0,1,2}),
//     computes 2^delayIdx on a HARD-CODED 100ms baseInterval, adds RandomBackoff
//     and then STACKS config.delay (initDelay) on top. The two distributions
//     therefore do NOT align within ±10% in absolute terms across attempt
//     indices (retry/resty mean ratio ≈ 1.22 / 0.92 / 0.76 for k=1/2/3). Each
//     library DOES match its own closed-form theory within ±10% (mean) / ±25%
//     (variance), which is the correctness guarantee this file pins; the
//     cross-library divergence is logged, not asserted as a false alignment.
package integration

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shengyanli1982/resty"
	"github.com/shengyanli1982/retry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Shared alignment parameters (15-eco §2.2/§2.3, roadmap §6.1). Both libraries
// are driven with the same nominal budget/base/jitter so any divergence is a
// genuine semantic difference, not a configuration mismatch.
const (
	// raAttempts is the shared retry budget n (attempts=3 / SetRetryCount=3).
	raAttempts = 3
	// raInitDelay is the aligned base/init delay (500ms) for both libraries.
	raInitDelay = 500 * time.Millisecond
	// raJitter is the aligned jitter parameter (3.0).
	raJitter = 3.0
	// raFactor is retry's growth factor (1.0, the v0.1.9 default).
	raFactor = 1.0
	// raRestyMax is resty's backoff cap (30s, the library default).
	raRestyMax = 30 * time.Second
	// raSamples is the per-attempt-index distribution sample count (≫ 30).
	raSamples = 2000
	// raMeanTol is the ± tolerance for mean alignment against each library's
	// own closed-form theory (roadmap §6.4).
	raMeanTol = 0.10
	// raVarTol is the looser ± tolerance for variance alignment (variance
	// estimates are noisier than means, so the band is wider).
	raVarTol = 0.25
	// raEpsMS absorbs time.Duration nanosecond truncation in envelope checks.
	raEpsMS = 1e-3
	// raFastBackoff keeps engine-driven scenarios fast (NOT used for the
	// distribution sampling, which calls backoff functions directly).
	raFastBackoff = time.Millisecond
	// raEngineRuns is the number of engine executions in the wiring check.
	raEngineRuns = 40
)

// raMoments holds a backoff distribution's theoretical moments in milliseconds.
type raMoments struct {
	mean     float64 // ms
	variance float64 // ms^2
	min      float64 // ms
	max      float64 // ms
}

// raRestyTheory computes the closed-form moments of resty JitterBackoff(base,
// max, ratio) at a 1-based attempt (retry_backoff.go):
//
//	d = min(base * 2^(attempt-1) * U[1/ratio, ratio], max)
//
// The multiplier is uniform on [1/ratio, ratio), so the mean/variance follow
// the uniform-distribution formulas scaled by exp = base*2^(attempt-1).
func raRestyTheory(base, maxCap time.Duration, ratio float64, attempt int) raMoments {
	expMS := float64(base) / float64(time.Millisecond) * math.Pow(2, float64(attempt-1))
	lo := expMS / ratio
	hi := expMS * ratio
	maxMS := float64(maxCap) / float64(time.Millisecond)
	if hi > maxMS { // cap arm reached: distribution degenerates toward max.
		hi = maxMS
	}
	mean := (lo + hi) / 2
	variance := math.Pow(hi-lo, 2) / 12
	return raMoments{mean: mean, variance: variance, min: lo, max: hi}
}

// raRetryTheory computes the EXACT moments of retry v0.1.9's built-in default
// backoff at a 1-based count by enumerating its discrete distribution
// (retry.go L173-L183 + backoff.go):
//
//	delayIdx = int64(U*jitter + count*factor)   // count*factor is integral for factor=1
//	backoff  = ExponentialBackoff(delayIdx) + RandomBackoff(delayIdx) + initDelay
//	           = 2^delayIdx*100ms + int63n(delayIdx)*100ms + initDelay
//
// For jitter=3.0, factor=1.0: delayIdx ∈ {count, count+1, count+2}, each with
// probability 1/3; given delayIdx=d, the random term is uniform over {0..d-1}
// in 100ms steps. All (d, r) atoms are enumerated with their exact weights.
func raRetryTheory(count int, jitter, factor float64, initDelay time.Duration) raMoments {
	const baseIntervalMS = 100.0 // retry's hard-coded baseInterval (backoff.go).
	initMS := float64(initDelay) / float64(time.Millisecond)

	var sumP, sumX, sumX2 float64
	minV, maxV := math.MaxFloat64, -math.MaxFloat64

	// int64(U*jitter) takes values off ∈ {0 .. ceil(jitter)-1}; each offset's
	// probability is the width of the U range mapping onto it.
	maxOffset := int64(math.Ceil(jitter))
	for off := int64(0); off < maxOffset; off++ {
		lo, hi := float64(off)/jitter, float64(off+1)/jitter
		if hi > 1 {
			hi = 1
		}
		pOff := hi - lo
		if pOff <= 0 {
			continue
		}
		d := float64(count)*factor + float64(off) // delayIdx (integral here).
		di := int64(d)
		if di <= 0 {
			di = 5 // retry.go L177-179 defaultDelayNum guard.
			d = float64(di)
		}
		expMS := math.Pow(2, d) * baseIntervalMS
		// RandomBackoff(di) = int63n(di)*100ms, uniform over {0 .. di-1}.
		for r := int64(0); r < di; r++ {
			x := expMS + float64(r)*baseIntervalMS + initMS
			p := pOff / float64(di)
			sumP += p
			sumX += p * x
			sumX2 += p * x * x
			minV = math.Min(minV, x)
			maxV = math.Max(maxV, x)
		}
	}
	mean := sumX / sumP
	return raMoments{mean: mean, variance: sumX2/sumP - mean*mean, min: minV, max: maxV}
}

// raSampleResty draws n samples of resty's real JitterBackoff at one attempt.
func raSampleResty(attempt, n int) []float64 {
	bf := resty.JitterBackoff(raInitDelay, raRestyMax, raJitter)
	out := make([]float64, n)
	for i := range out {
		out[i] = float64(bf(attempt, nil, nil)) / float64(time.Millisecond)
	}
	return out
}

// raSampleRetry draws n samples of retry v0.1.9's real built-in backoff at one
// count, using retry's EXPORTED backoff primitives and replicating the engine's
// delay-index formula verbatim (retry.go L173/L183). math/rand/v2 Float64 is
// distributionally identical to the math/rand Float64 the engine uses.
func raSampleRetry(count, n int) []float64 {
	combine := retry.CombineBackoffs(retry.ExponentialBackoff, retry.RandomBackoff)
	out := make([]float64, n)
	for i := range out {
		idx := int64(rand.Float64()*raJitter + float64(count)*raFactor) // retry.go L173
		if idx <= 0 {
			idx = 5 // retry.go L177-179 guard.
		}
		out[i] = float64(combine(idx)+raInitDelay) / float64(time.Millisecond) // retry.go L183
	}
	return out
}

func raMean(xs []float64) float64 {
	var s float64
	for _, x := range xs {
		s += x
	}
	return s / float64(len(xs))
}

func raVariance(xs []float64) float64 {
	m := raMean(xs)
	var s float64
	for _, x := range xs {
		s += (x - m) * (x - m)
	}
	return s / float64(len(xs))
}

func raMinMax(xs []float64) (float64, float64) {
	lo, hi := xs[0], xs[0]
	for _, x := range xs[1:] {
		lo = math.Min(lo, x)
		hi = math.Max(hi, x)
	}
	return lo, hi
}

// raDeadServer returns the URL of a closed loopback server so every request
// fails fast with a transport (connection-refused) error, driving resty's retry
// loop without touching the external network.
func raDeadServer(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := srv.URL
	srv.Close()
	return url
}

// raSeqCallback implements retry.Callback, capturing the OnRetry count sequence.
type raSeqCallback struct {
	mu  sync.Mutex
	seq []int64
}

func (c *raSeqCallback) OnRetry(count int64, _ time.Duration, _ error) {
	c.mu.Lock()
	c.seq = append(c.seq, count)
	c.mu.Unlock()
}

// TestRetryAlignBackoffDistribution covers 15-eco §8.1 row 1 / roadmap §6.1:
// "相同参数下退避时长分布统计对齐" using distribution statistics (mean/variance,
// ±tolerance) rather than per-value assertions (roadmap §6.4).
//
// Each library is asserted against its OWN closed-form theory (the correctness
// guarantee). The cross-library absolute means do NOT align within ±10% because
// the two backoff models differ structurally (see the file doc R6 findings);
// the per-attempt ratio is logged so the drift is visible and pinned by the
// per-library theory checks.
func TestRetryAlignBackoffDistribution(t *testing.T) {
	for k := 1; k <= raAttempts; k++ {
		restyS := raSampleResty(k, raSamples)
		retryS := raSampleRetry(k, raSamples)

		restyT := raRestyTheory(raInitDelay, raRestyMax, raJitter, k)
		retryT := raRetryTheory(k, raJitter, raFactor, raInitDelay)

		restyMean, retryMean := raMean(restyS), raMean(retryS)
		restyVar, retryVar := raVariance(restyS), raVariance(retryS)

		// (a) resty matches its own §2.3 closed form.
		assert.InDelta(t, restyT.mean, restyMean, restyT.mean*raMeanTol,
			"resty JitterBackoff mean vs own theory at attempt %d", k)
		assert.InDelta(t, restyT.variance, restyVar, restyT.variance*raVarTol,
			"resty JitterBackoff variance vs own theory at attempt %d", k)
		rLo, rHi := raMinMax(restyS)
		assert.GreaterOrEqual(t, rLo, restyT.min-raEpsMS, "resty envelope min at attempt %d", k)
		assert.LessOrEqual(t, rHi, restyT.max+raEpsMS, "resty envelope max at attempt %d", k)

		// (b) retry matches its own v0.1.9 closed form.
		assert.InDelta(t, retryT.mean, retryMean, retryT.mean*raMeanTol,
			"retry built-in backoff mean vs own theory at count %d", k)
		assert.InDelta(t, retryT.variance, retryVar, retryT.variance*raVarTol,
			"retry built-in backoff variance vs own theory at count %d", k)
		tLo, tHi := raMinMax(retryS)
		assert.GreaterOrEqual(t, tLo, retryT.min-raEpsMS, "retry envelope min at count %d", k)
		assert.LessOrEqual(t, tHi, retryT.max+raEpsMS, "retry envelope max at count %d", k)

		// (c) Cross-library relationship (R6 drift): logged, not asserted as a
		// false ±10% alignment. Both libraries grow exponentially with the
		// attempt index, but retry's additive-jitter + stacked-initDelay model
		// yields a different absolute mean per attempt.
		t.Logf("k=%d: resty mean=%.1fms var=%.0f (theory %.1f/%.0f) | retry mean=%.1fms var=%.0f (theory %.1f/%.0f) | retry/resty=%.3f",
			k, restyMean, restyVar, restyT.mean, restyT.variance,
			retryMean, retryVar, retryT.mean, retryT.variance, retryMean/restyMean)
	}
}

// TestRetryAlignRestyEngineBackoff proves resty's retry ENGINE actually invokes
// the composed JitterBackoff(500ms, 30s, 3.0) at each 1-based attempt and that
// the engine-produced durations land in the JitterBackoff envelope. The
// recording wrapper returns a tiny wait so the loop stays fast; the RECORDED
// values (not the waits) are the distribution under test. This bridges the
// direct-formula sampling above to the real engine path.
func TestRetryAlignRestyEngineBackoff(t *testing.T) {
	dead := raDeadServer(t)

	var mu sync.Mutex
	recorded := map[int][]float64{}
	realJitter := resty.JitterBackoff(raInitDelay, raRestyMax, raJitter)
	recorder := func(attempt int, resp *resty.Response, err error) time.Duration {
		d := realJitter(attempt, resp, err)
		mu.Lock()
		recorded[attempt] = append(recorded[attempt], float64(d)/float64(time.Millisecond))
		mu.Unlock()
		return raFastBackoff // keep the engine wait ~1ms.
	}

	client := resty.New().
		SetBaseURL(dead).
		SetRetryCount(raAttempts).
		SetBackoffFunc(recorder).
		AddRetryCondition(func(context.Context, *resty.Request, *resty.Response, error) bool { return true }).
		SetTimeout(2 * time.Second)
	defer client.Close()

	for i := 0; i < raEngineRuns; i++ {
		_, _ = client.R().SetContext(context.Background()).Get("/align")
	}

	// The engine schedules raAttempts retries → backoff is invoked once per run
	// at each attempt 1..raAttempts.
	for k := 1; k <= raAttempts; k++ {
		require.Len(t, recorded[k], raEngineRuns,
			"engine must invoke backoff once per run at attempt %d", k)
		theory := raRestyTheory(raInitDelay, raRestyMax, raJitter, k)
		lo, hi := raMinMax(recorded[k])
		assert.GreaterOrEqual(t, lo, theory.min-raEpsMS, "engine backoff envelope min at attempt %d", k)
		assert.LessOrEqual(t, hi, theory.max+raEpsMS, "engine backoff envelope max at attempt %d", k)
	}
}

// TestRetryAlignAttemptSequence covers 15-eco §8.1 row 2 / roadmap §6.1:
// resty OnRetry attempt sequence [1,2,3] (1-based) vs retry OnRetry count
// sequence. Reading retry v0.1.9 confirms its count is also 1-based (result.count
// increments to 1 on the first execution; callback.OnRetry receives it), so the
// two hook sequences are identical [1,2,3] under the same nominal budget (3).
func TestRetryAlignAttemptSequence(t *testing.T) {
	// resty: SetRetryCount(3) → OnRetry attempt sequence [1,2,3].
	dead := raDeadServer(t)
	var restySeq []int
	rc := resty.New().
		SetBaseURL(dead).
		SetRetryCount(raAttempts).
		SetBackoffFunc(resty.FixedBackoff(raFastBackoff)).
		AddRetryCondition(func(context.Context, *resty.Request, *resty.Response, error) bool { return true }).
		OnRetry(func(_ context.Context, _ *resty.Request, _ *resty.Response, _ error, attempt int) {
			restySeq = append(restySeq, attempt)
		}).
		SetTimeout(2 * time.Second)
	defer rc.Close()
	_, _ = rc.R().SetContext(context.Background()).Get("/align")

	// retry: WithAttempts(3) → OnRetry count sequence [1,2,3].
	cb := &raSeqCallback{}
	fn := func() (any, error) {
		return nil, errors.New("always fail")
	}
	conf := retry.NewConfig().
		WithAttempts(uint64(raAttempts)).
		WithRetryIfFunc(func(error) bool { return true }).
		WithCallback(cb).
		WithBackOffFunc(func(int64) time.Duration { return raFastBackoff }).
		WithInitDelay(raFastBackoff)
	_ = retry.Do(fn, conf)

	// Alignment: identical 1-based hook sequences.
	assert.Equal(t, []int{1, 2, 3}, restySeq, "resty OnRetry attempt sequence must be 1-based [1,2,3]")
	assert.Equal(t, []int64{1, 2, 3}, cb.seq, "retry OnRetry count sequence must be 1-based [1,2,3]")

	// Count-origin confirmation: both start at 1 (neither is 0-based).
	require.NotEmpty(t, restySeq)
	require.NotEmpty(t, cb.seq)
	assert.EqualValues(t, 1, restySeq[0], "resty attempt origin")
	assert.EqualValues(t, 1, cb.seq[0], "retry count origin")
}

// TestRetryAlignExhaustion covers roadmap §6.1: when every attempt fails, both
// libraries surface a distinct "retries exhausted" error and run the same total
// number of executions — under the CORRECT equal-execution mapping
// retryAttempts = restyRetryCount + 1 (R6 drift from 15-eco §2.2, which claims
// WithAttempts(n) ≡ SetRetryCount(n)). Error TYPES differ by design (semantic
// alignment only, per the task: "不要求错误类型相同").
func TestRetryAlignExhaustion(t *testing.T) {
	const totalExecs = 3

	// resty: SetRetryCount(totalExecs-1) → totalExecs executions, exhaustion
	// error wraps ErrRetryExhausted (transport error from the dead server).
	dead := raDeadServer(t)
	var restyConds int32
	rc := resty.New().
		SetBaseURL(dead).
		SetRetryCount(totalExecs - 1).
		SetBackoffFunc(resty.FixedBackoff(raFastBackoff)).
		AddRetryCondition(func(context.Context, *resty.Request, *resty.Response, error) bool {
			atomic.AddInt32(&restyConds, 1) // HK-004 is evaluated once per attempt.
			return true
		}).
		SetTimeout(2 * time.Second)
	defer rc.Close()
	_, restyErr := rc.R().SetContext(context.Background()).Get("/align")

	require.Error(t, restyErr, "resty must surface an error after exhaustion")
	assert.ErrorIs(t, restyErr, resty.ErrRetryExhausted, "resty exhaustion must wrap ErrRetryExhausted")
	assert.EqualValues(t, totalExecs, atomic.LoadInt32(&restyConds),
		"resty total executions = retryCount + 1")

	// retry: WithAttempts(totalExecs) → totalExecs executions, exhaustion error.
	var retryExecs int64
	fn := func() (any, error) {
		atomic.AddInt64(&retryExecs, 1)
		return nil, errors.New("always fail")
	}
	conf := retry.NewConfig().
		WithAttempts(uint64(totalExecs)).
		WithRetryIfFunc(func(error) bool { return true }).
		WithBackOffFunc(func(int64) time.Duration { return raFastBackoff }).
		WithInitDelay(raFastBackoff).
		WithDetail(true) // populate ExecErrors for the per-execution count check.
	res := retry.Do(fn, conf)

	assert.False(t, res.IsSuccess(), "retry must not report success")
	assert.ErrorIs(t, res.TryError(), retry.ErrorRetryAttemptsExceeded, "retry exhaustion error")
	assert.EqualValues(t, totalExecs, res.Count(), "retry Result.Count() = attempts")
	assert.EqualValues(t, totalExecs, atomic.LoadInt64(&retryExecs), "retry total executions")
	assert.Len(t, res.ExecErrors(), totalExecs, "retry records one exec error per execution")

	// Semantic-level alignment: identical total execution count under the
	// corrected mapping, and both surface a dedicated exhaustion sentinel.
	t.Logf("exhaustion aligned at %d total executions: resty=%v | retry=%v (mapping: retryAttempts = restyRetryCount + 1)",
		totalExecs, restyErr, res.TryError())
}
