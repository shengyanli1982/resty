package resty

import (
	"context"
	"time"

	"github.com/go-logr/logr"
)

// ctxKey is the unexported type of the context keys injected by the engine
// (11-api §8.2: keys MUST be unexported and values MUST be read through the
// exported *FromContext getters below).
//
// Write side (engine/middleware, same package): inject the per-logical-request
// values with a single context.WithValue(ctx, ctxKeyEngineValues, &engineValues{...})
// (the request ID and the UTC start time travel together in one struct so the
// hooked path stays at one valueCtx layer, decision O4); inject the per-attempt
// number with ctxKeyAttempt and the client name with ctxKeyClientName, storing
// exactly the types documented on each constant; inject the logger with
// logr.NewContext so that LoggerFromContext (a logr lookup alias) finds it.
type ctxKey int

const (
	ctxKeyEngineValues ctxKey = iota // *engineValues: logical request ID + UTC start time (shared by all retry attempts)
	ctxKeyAttempt                    // int: current attempt number (1-based, aligned with OnRetry)
	ctxKeyClientName                 // string: Client logical name (set via Client.SetName)
)

// engineValues carries the per-logical-request context values the engine
// injects once in injectRequestValues (11-api §8.1/§8.2): the logical request
// ID (shared by all retry attempts) and the UTC start time. Bundling both into
// a single heap struct behind one context key collapses the two historical
// valueCtx layers (request ID + start time) into one, so a hooked request pays
// one WithValue plus one &engineValues allocation instead of two of each
// (decision O4). The getters below read the fields back; a missing key yields
// the same ""/zero-time fallbacks as before the merge.
type engineValues struct {
	id        string    // logical request ID, non-empty (T-161)
	startedAt time.Time // logical request start time, UTC (T-163)
}

// RequestIDFromContext returns the logical request ID carried by ctx. The ID
// is shared by all retry attempts of the same logical request. It returns ""
// when no ID has been injected (11-api §8.2).
func RequestIDFromContext(ctx context.Context) string {
	ev, _ := ctx.Value(ctxKeyEngineValues).(*engineValues)
	if ev == nil {
		return ""
	}
	return ev.id
}

// AttemptFromContext returns the current attempt number carried by ctx
// (1-based, aligned with OnRetry). It returns 0 when no attempt has been
// injected (11-api §8.2).
func AttemptFromContext(ctx context.Context) int {
	v, _ := ctx.Value(ctxKeyAttempt).(int)
	return v
}

// StartedAtFromContext returns the time the logical request started, in UTC.
// It returns the zero time.Time when no start time has been injected
// (11-api §8.2).
func StartedAtFromContext(ctx context.Context) time.Time {
	ev, _ := ctx.Value(ctxKeyEngineValues).(*engineValues)
	if ev == nil {
		return time.Time{}
	}
	return ev.startedAt
}

// ClientNameFromContext returns the logical name of the Client that issued
// the request (set via Client.SetName). It returns "" when the client is
// unnamed or no name has been injected (11-api §8.2).
func ClientNameFromContext(ctx context.Context) string {
	v, _ := ctx.Value(ctxKeyClientName).(string)
	return v
}

// LoggerFromContext returns the engine logger carried by ctx. It is an alias
// for the logr context lookup (logr.FromContextOrDiscard, which implements the
// §8.2 contract "return a discard logger when none was injected"): the engine
// injects the logger with logr.NewContext, so third-party code calling
// logr.FromContext directly observes the same logger (11-api §8.2).
func LoggerFromContext(ctx context.Context) logr.Logger {
	return logr.FromContextOrDiscard(ctx)
}
