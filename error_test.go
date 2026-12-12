package resty

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// This file covers the M1 portion of the error model (11-api §7): sentinel
// errors, *CodecError behavior (T-155) and the %w wrap rules (§7.4).
// T-154 (*HookError) and T-156 (retry exhaustion) depend on the M2 hook and
// retry engines and are not covered here.

// allSentinels lists the M1 sentinel errors with their SSOT-frozen messages
// (11-api §7.2).
var allSentinels = []struct {
	err  error
	want string
}{
	{ErrCodecNotFound, "resty: codec not found for content type"},
	{ErrEncoderNotFound, "resty: encoder not found for content type"},
	{ErrDecoderNotFound, "resty: decoder not found for content type"},
	{ErrBodyStreamNoRetry, "resty: body stream does not support retry"},
	{ErrClientClosed, "resty: client is closed"},
	{ErrRetryExhausted, "resty: retry attempts exhausted"},
}

// TestError_Sentinel_Messages verifies each sentinel error exists and carries
// the exact message frozen in 11-api §7.2.
func TestError_Sentinel_Messages(t *testing.T) {
	for _, s := range allSentinels {
		require.NotNil(t, s.err)
		require.EqualError(t, s.err, s.want)
	}
}

// TestError_Sentinel_Distinct verifies errors.Is discriminates the sentinels:
// each matches itself and none matches another, EXCEPT the codec-miss
// hierarchy — the operation-specific ErrEncoderNotFound / ErrDecoderNotFound
// deliberately match the generic ErrCodecNotFound umbrella (one-directional:
// the generic never matches a specific one), so callers can branch at either
// granularity (11-api §7.2; error.go codecMissError.Is).
func TestError_Sentinel_Distinct(t *testing.T) {
	// codecMissChildren are the operation-specific sentinels that sit under
	// the generic ErrCodecNotFound umbrella.
	codecMissChildren := map[error]bool{
		ErrEncoderNotFound: true,
		ErrDecoderNotFound: true,
	}
	// isUmbrellaHit reports whether a (specific codec miss) is expected to
	// match b (the generic umbrella sentinel).
	isUmbrellaHit := func(a, b error) bool {
		return b == ErrCodecNotFound && codecMissChildren[a]
	}

	for i, a := range allSentinels {
		require.ErrorIs(t, a.err, a.err, "sentinel must match itself")
		for j, b := range allSentinels {
			if i == j {
				continue
			}
			if isUmbrellaHit(a.err, b.err) {
				require.ErrorIs(t, a.err, b.err,
					"a specific codec-miss sentinel must match the ErrCodecNotFound umbrella")
				continue
			}
			require.NotErrorIs(t, a.err, b.err, "distinct sentinels must not match")
		}
	}

	// The umbrella relationship is one-directional: the generic
	// ErrCodecNotFound does NOT match a specific operation sentinel (a generic
	// codec miss carries no encode/decode side information), and the two
	// specific sentinels stay mutually exclusive.
	require.NotErrorIs(t, ErrCodecNotFound, ErrEncoderNotFound)
	require.NotErrorIs(t, ErrCodecNotFound, ErrDecoderNotFound)
	require.NotErrorIs(t, ErrEncoderNotFound, ErrDecoderNotFound)
	require.NotErrorIs(t, ErrDecoderNotFound, ErrEncoderNotFound)
}

// TestError_CodecError_Fields is T-155 (14-testing §3.2.6; 11-api §7.3): a
// decoder registry miss must surface as *CodecError{Op:"decode",
// ContentType:"text/csv", NotFound:true}, with Unwrap returning Err and
// Error() rendering the "resty: " package prefix (P2-4), the operation, the
// content-type key and the underlying error.
func TestError_CodecError_Fields(t *testing.T) {
	c := New()

	dec, ce := lookupDecoder(c.decoders, "text/csv")

	require.Nil(t, dec)
	require.NotNil(t, ce)
	require.Equal(t, "decode", ce.Op)
	require.Equal(t, "text/csv", ce.ContentType)
	require.True(t, ce.NotFound)
	require.False(t, ce.Panicked)
	require.ErrorIs(t, ce, ErrCodecNotFound, "Err field must wrap the ErrCodecNotFound sentinel")

	// Unwrap returns Err verbatim (11-api §7.3).
	require.Same(t, ce.Err, ce.Unwrap())

	// Error() renders the structured context carried by the error, led by the
	// "resty: " package prefix shared with HookError and all sentinels (P2-4:
	// every engine-produced error is filterable by prefix in logs/aggregation).
	msg := ce.Error()
	require.NotEmpty(t, msg)
	require.EqualError(t, ce,
		"resty: decode codec [text/csv]: resty: decoder not found for content type",
		"P2-4: the CodecError rendering carries the resty: package prefix")
	require.Contains(t, msg, ce.Op)
	require.Contains(t, msg, ce.ContentType)
	require.Contains(t, msg, ce.Err.Error())
}

// TestError_CodecError_WrapChain verifies the wrap rule 11-api §7.4 #1: the
// engine wraps errors with %w, preserving the errors.Is/errors.As chain
// through arbitrary nesting.
func TestError_CodecError_WrapChain(t *testing.T) {
	base := &CodecError{
		Op:          "encode",
		ContentType: "text/csv",
		NotFound:    true,
		Err:         ErrCodecNotFound,
	}
	level1 := fmt.Errorf("prepare body: %w", base)
	level2 := fmt.Errorf("execute request: %w", level1)

	// errors.Is walks the full chain down to the sentinel.
	require.ErrorIs(t, level2, ErrCodecNotFound)
	require.ErrorIs(t, level2, base, "pointer identity must survive wrapping")

	// errors.As recovers the structured *CodecError with its context.
	var target *CodecError
	require.ErrorAs(t, level2, &target)
	require.Same(t, base, target)
	require.Equal(t, "encode", target.Op)
	require.Equal(t, "text/csv", target.ContentType)
	require.True(t, target.NotFound)

	// A single Unwrap step returns the wrapped error itself.
	require.Same(t, base, errors.Unwrap(level1))
}
