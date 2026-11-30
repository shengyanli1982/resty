package resty

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// This file covers Content-Type routing at the registry level (14-testing
// §3.2.3 T-122~T-125; 11-api §6 rules C1~C4). End-to-end registration via
// SetEncoder/SetDecoder lives in client_codec_test.go; the adapter cases
// T-126/T-127 live in codec_test.go.

// TestCodec_MimeParseMediaType_StripParams is T-122 (14-testing §3.2.3;
// 11-api §6 C1): a Content-Type carrying media type parameters such as
// "charset=utf-8" must be parsed with mime.ParseMediaType and route to the
// bare "application/json" decoder.
func TestCodec_MimeParseMediaType_StripParams(t *testing.T) {
	c := New()

	dec, ce := lookupDecoder(c.decoders, "application/json; charset=utf-8")

	require.Nil(t, ce, "routing must succeed after stripping parameters")
	require.Equal(t, jsonDecoder{}, dec, "must route to the registered application/json decoder")
}

// TestCodec_CaseInsensitive is T-123 (14-testing §3.2.3; 11-api §6 C2):
// the routing key is lower-cased before the lookup, so a mixed-case
// Content-Type must still hit the registered decoder.
func TestCodec_CaseInsensitive(t *testing.T) {
	c := New()

	dec, ce := lookupDecoder(c.decoders, "Application/JSON")

	require.Nil(t, ce, "mixed-case Content-Type must match")
	require.Equal(t, jsonDecoder{}, dec, "must route to the registered application/json decoder")
}

// TestCodec_NotFound_EncoderShortCircuit is T-124 (14-testing §3.2.3;
// 11-api §6 C3): an unregistered request Content-Type must short-circuit
// with *CodecError{Op:"encode", NotFound:true}; the Err field carries the
// operation-specific ErrEncoderNotFound sentinel, which also matches the
// generic ErrCodecNotFound umbrella so errors.Is keeps working at either
// granularity (error.go codecMissError).
func TestCodec_NotFound_EncoderShortCircuit(t *testing.T) {
	c := New()

	enc, ce := lookupEncoder(c.encoders, "text/csv")

	require.Nil(t, enc, "no encoder may be returned on a registry miss")
	require.NotNil(t, ce, "a miss must produce a *CodecError, never a silent fallback")
	require.Equal(t, "encode", ce.Op)
	require.Equal(t, "text/csv", ce.ContentType)
	require.True(t, ce.NotFound)
	require.False(t, ce.Panicked)
	require.ErrorIs(t, ce, ErrEncoderNotFound, "an encode miss must carry the specific ErrEncoderNotFound sentinel")
	require.ErrorIs(t, ce, ErrCodecNotFound, "the specific sentinel must also match the ErrCodecNotFound umbrella")
	require.NotErrorIs(t, ce, ErrDecoderNotFound, "an encode miss must not match the decoder sentinel")
}

// TestCodec_NotFound_DecoderShortCircuit is T-125 (14-testing §3.2.3;
// 11-api §6 C4): an unregistered response Content-Type must short-circuit
// with *CodecError{Op:"decode", NotFound:true} instead of silently skipping
// the decode step; the Err field carries the operation-specific
// ErrDecoderNotFound sentinel, which also matches the generic
// ErrCodecNotFound umbrella (error.go codecMissError).
func TestCodec_NotFound_DecoderShortCircuit(t *testing.T) {
	c := New()

	dec, ce := lookupDecoder(c.decoders, "text/csv")

	require.Nil(t, dec, "no decoder may be returned on a registry miss")
	require.NotNil(t, ce, "a miss must produce a *CodecError, never a silent skip")
	require.Equal(t, "decode", ce.Op)
	require.Equal(t, "text/csv", ce.ContentType)
	require.True(t, ce.NotFound)
	require.False(t, ce.Panicked)
	require.ErrorIs(t, ce, ErrDecoderNotFound, "a decode miss must carry the specific ErrDecoderNotFound sentinel")
	require.ErrorIs(t, ce, ErrCodecNotFound, "the specific sentinel must also match the ErrCodecNotFound umbrella")
	require.NotErrorIs(t, ce, ErrEncoderNotFound, "a decode miss must not match the encoder sentinel")
}

// TestCodec_EncoderLookup_UnparsableContentType covers the parse-failure
// branch of lookupEncoder (11-api §6 C1/C3): a Content-Type that is not a
// syntactically valid media type — including the empty string — must
// short-circuit with *CodecError{Op:"encode", NotFound:true} whose ContentType
// carries the raw input as debugging context (codecKey ok==false contract;
// mirrors the decoder-side normalization rules T-122~T-125).
func TestCodec_EncoderLookup_UnparsableContentType(t *testing.T) {
	c := New()

	tests := []struct {
		name        string
		contentType string
	}{
		{name: "empty", contentType: ""},
		{name: "unterminated quoted param", contentType: `application/json; charset="unterminated`},
		{name: "empty param attribute", contentType: "text/plain; =baz"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			enc, ce := lookupEncoder(c.encoders, tt.contentType)

			require.Nil(t, enc, "an unparsable Content-Type must not return an encoder")
			require.NotNil(t, ce, "an unparsable Content-Type must short-circuit (C3: never fall back silently)")
			require.Equal(t, "encode", ce.Op)
			require.Equal(t, tt.contentType, ce.ContentType,
				"a parse failure keeps the raw input as debugging context")
			require.True(t, ce.NotFound)
			require.False(t, ce.Panicked)
			require.ErrorIs(t, ce, ErrEncoderNotFound, "an encode miss must carry the specific ErrEncoderNotFound sentinel")
			require.ErrorIs(t, ce, ErrCodecNotFound, "the specific sentinel must also match the ErrCodecNotFound umbrella")
		})
	}
}
