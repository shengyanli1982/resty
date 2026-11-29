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
// Write side (engine/middleware, same package): inject with
// context.WithValue(ctx, ctxKeyRequestID, id) etc., storing exactly the types
// documented on each constant; inject the logger with logr.NewContext so that
// LoggerFromContext (a logr lookup alias) finds it.
type ctxKey int

const (
	ctxKeyRequestID  ctxKey = iota // string: logical request ID, shared by all retry attempts
	ctxKeyAttempt                  // int: current attempt number (1-based, aligned with OnRetry)
	ctxKeyStartedAt                // time.Time: logical request start time (UTC)
	ctxKeyClientName               // string: Client logical name (set via Client.SetName)
)

// RequestIDFromContext returns the logical request ID carried by ctx. The ID
// is shared by all retry attempts of the same logical request. It returns ""
// when no ID has been injected (11-api §8.2).
func RequestIDFromContext(ctx context.Context) string {
	v, _ := ctx.Value(ctxKeyRequestID).(string)
	return v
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
	v, _ := ctx.Value(ctxKeyStartedAt).(time.Time)
	return v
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
