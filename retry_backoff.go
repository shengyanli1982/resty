package resty

import (
	"math"
	"math/rand/v2"
	"time"
)

// BackoffFunc computes the wait duration before the retry identified by
// attempt. attempt is 1-based (aligned with shengyanli1982/retry count
// semantics): attempt=1 means the first request failed and the first retry
// is about to be scheduled.
//
// resp may be nil (network error scenarios); err may be nil (retries
// triggered by an HTTP status code).
type BackoffFunc func(attempt int, resp *Response, err error) time.Duration

// FixedBackoff returns a BackoffFunc that waits a constant interval between
// retries, regardless of the attempt number (semantically aligned with
// retry.FixedBackoff).
func FixedBackoff(interval time.Duration) BackoffFunc {
	return func(attempt int, resp *Response, err error) time.Duration {
		return interval
	}
}

// ExponentialBackoff returns a BackoffFunc implementing exponential backoff
// (semantically aligned with retry.ExponentialBackoff).
//
// Formula: min(base * 2^(attempt-1), max). Computed durations that exceed max
// or overflow time.Duration (non-positive after conversion) are capped at max.
// Default values aligned with the retry library: base=500ms, max=30s.
func ExponentialBackoff(base, max time.Duration) BackoffFunc {
	return func(attempt int, resp *Response, err error) time.Duration {
		d := time.Duration(float64(base) * math.Pow(2, float64(attempt-1)))
		if d > max || d <= 0 {
			return max
		}
		return d
	}
}

// JitterBackoff returns a BackoffFunc implementing exponential backoff with
// jitter (semantically aligned with retry.CombineBackoffs(Exponential,
// Random)).
//
// Formula: min(base * 2^(attempt-1) * rand[1/ratio, ratio], max). Computed
// durations that exceed max or overflow time.Duration (non-positive after
// conversion) are capped at max.
// Default values aligned with the retry library NewConfig(): base=500ms,
// max=30s, ratio=3.0.
//
// The returned BackoffFunc is safe for concurrent use by multiple goroutines:
// the math/rand/v2 top-level random source is concurrency-safe.
func JitterBackoff(base, max time.Duration, ratio float64) BackoffFunc {
	return func(attempt int, resp *Response, err error) time.Duration {
		exp := float64(base) * math.Pow(2, float64(attempt-1))
		jitter := exp * (1.0/ratio + rand.Float64()*(ratio-1.0/ratio))
		d := time.Duration(jitter)
		if d > max || d <= 0 {
			return max
		}
		return d
	}
}

// DefaultBackoff returns the default resty backoff strategy.
//
// It is aligned with the retry.NewConfig() defaults: initDelay=500ms,
// factor=1.0 (equivalent to 2^attempt exponential growth), jitter=3.0,
// i.e. JitterBackoff(500*time.Millisecond, 30*time.Second, 3.0).
func DefaultBackoff() BackoffFunc {
	return JitterBackoff(500*time.Millisecond, 30*time.Second, 3.0)
}
