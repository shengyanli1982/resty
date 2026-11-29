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
// ErrCodecNotFound sentinel so errors.Is keeps working.
func TestCodec_NotFound_EncoderShortCircuit(t *testing.T) {
	c := New()

	enc, ce := lookupEncoder(c.encoders, "text/csv")

	require.Nil(t, enc, "no encoder may be returned on a registry miss")
	require.NotNil(t, ce, "a miss must produce a *CodecError, never a silent fallback")
	require.Equal(t, "encode", ce.Op)
	require.Equal(t, "text/csv", ce.ContentType)
	require.True(t, ce.NotFound)
	require.False(t, ce.Panicked)
	require.ErrorIs(t, ce, ErrCodecNotFound, "Err field must wrap the ErrCodecNotFound sentinel")
}

// TestCodec_NotFound_DecoderShortCircuit is T-125 (14-testing §3.2.3;
// 11-api §6 C4): an unregistered response Content-Type must short-circuit
// with *CodecError{Op:"decode", NotFound:true} instead of silently skipping
// the decode step.
func TestCodec_NotFound_DecoderShortCircuit(t *testing.T) {
	c := New()

	dec, ce := lookupDecoder(c.decoders, "text/csv")

	require.Nil(t, dec, "no decoder may be returned on a registry miss")
	require.NotNil(t, ce, "a miss must produce a *CodecError, never a silent skip")
	require.Equal(t, "decode", ce.Op)
	require.Equal(t, "text/csv", ce.ContentType)
	require.True(t, ce.NotFound)
	require.False(t, ce.Panicked)
	require.ErrorIs(t, ce, ErrCodecNotFound, "Err field must wrap the ErrCodecNotFound sentinel")
}
