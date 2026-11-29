package resty

import "context"

// This file implements the three-layer timeout context constructors
// (internal contract C-03, 11-api §8.4):
//
//	totalTimeout   — bounds the whole logical request (all attempts + backoff)
//	requestTimeout — bounds a single attempt
//	retryTimeout   — caps a single backoff wait (caller wired in M2-07)
//
// Shared rule: a duration <= 0 disables its layer — the original context is
// passed through and no timer is created, keeping the zero-configuration hot
// path allocation-free (12-perf §6.2 rule 5: WithTimeout is called at most
// once per attempt, and only when the layer is enabled).

// noopCancel satisfies the context.CancelFunc return of the passthrough
// branches in this file without allocating a closure, so callers can defer
// the returned CancelFunc unconditionally.
func noopCancel() {}

// withTotalTimeout layers the Client.totalTimeout budget onto ctx (11-api
// §8.4: the outermost layer, wrapping every retry attempt and backoff wait). On
// expiry all derived per-attempt contexts are canceled in cascade, so every
// subsequent attempt fails immediately. totalTimeout <= 0 disables the layer
// (passthrough, no timer).
//
// The caller MUST defer the returned CancelFunc to release the timer; it is
// never nil.
func withTotalTimeout(ctx context.Context, c *Client) (context.Context, context.CancelFunc) {
	if c.totalTimeout <= 0 {
		return ctx, noopCancel
	}
	return context.WithTimeout(ctx, c.totalTimeout)
}

// withAttemptTimeout layers the per-attempt requestTimeout budget onto ctx
// (contract C-03, 11-api §3.4/§8.4). Resolution order: a positive
// request-level override ((*Request).SetTimeout) wins, otherwise the
// client-level requestTimeout applies; a resolved duration <= 0 disables the
// layer (passthrough, no timer). Expiry fails only the current attempt —
// retries may continue while the totalTimeout budget remains.
//
// The full per-attempt semantics ("every attempt builds a fresh child
// context from the value-injected parent; a canceled context is never
// reused", 11-api §8.3, 12-perf §3.3) take effect when the retry loop
// (M2-07) calls this function once per attempt.
func withAttemptTimeout(ctx context.Context, c *Client, r *Request) (context.Context, context.CancelFunc) {
	d := r.requestTimeout
	if d <= 0 {
		d = c.requestTimeout
	}
	if d <= 0 {
		return ctx, noopCancel
	}
	return context.WithTimeout(ctx, d)
}

// withRetryTimeout caps a single backoff wait between retry attempts
// (contract C-03, 11-api §8.4: prevents unbounded exponential growth).
// retryTimeout <= 0 means no cap (passthrough, no timer).
//
// M1 delivers the constructor per contract C-03; its only caller is the
// retry engine (retry.go, M2-07), which wraps the backoff sleep so that
// context cancellation also aborts the wait immediately (T-68/T-159).
func withRetryTimeout(ctx context.Context, c *Client) (context.Context, context.CancelFunc) { //nolint:unused // wired in M2-07 (retry.go backoff wait cap, T-159)
	if c.retryTimeout <= 0 {
		return ctx, noopCancel
	}
	return context.WithTimeout(ctx, c.retryTimeout)
}
