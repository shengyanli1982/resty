package resty

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// This file covers the EncoderFunc/DecoderFunc convenience adapters
// (11-api §6). Registry routing lives in codec_registry_test.go and
// end-to-end client registration in client_codec_test.go.

// TestCodec_EncoderFunc_Adapter is T-126 (14-testing §3.2.3): an
// EncoderFunc must satisfy Encoder and forward the writer, the value and
// the returned error verbatim to the wrapped function.
func TestCodec_EncoderFunc_Adapter(t *testing.T) {
	type payload struct{ Item string }
	want := payload{Item: "book"}
	sentinel := errors.New("encode boom")

	var calls int
	var gotW io.Writer
	var gotV any

	// Compile-time contract: the adapter satisfies Encoder (11-api §6).
	var enc Encoder = EncoderFunc(func(w io.Writer, v any) error {
		calls++
		gotW = w
		gotV = v
		return sentinel
	})

	var buf bytes.Buffer
	err := enc.Encode(&buf, want)

	require.Equal(t, 1, calls, "wrapped func must be invoked exactly once")
	require.Same(t, &buf, gotW, "writer must be passed through unchanged")
	require.Equal(t, want, gotV, "value must be passed through unchanged")
	require.ErrorIs(t, err, sentinel, "error must be returned verbatim")
}

// TestCodec_DecoderFunc_Adapter is T-127 (14-testing §3.2.3): a DecoderFunc
// must satisfy Decoder and forward the reader, the target pointer and the
// returned error verbatim to the wrapped function.
func TestCodec_DecoderFunc_Adapter(t *testing.T) {
	type result struct{ Item string }
	sentinel := errors.New("decode boom")

	var calls int
	var gotR io.Reader
	var gotV any

	// Compile-time contract: the adapter satisfies Decoder (11-api §6).
	var dec Decoder = DecoderFunc(func(r io.Reader, v any) error {
		calls++
		gotR = r
		gotV = v
		return sentinel
	})

	src := strings.NewReader("<item>book</item>")
	var dst result
	err := dec.Decode(src, &dst)

	require.Equal(t, 1, calls, "wrapped func must be invoked exactly once")
	require.Same(t, src, gotR, "reader must be passed through unchanged")
	require.Same(t, &dst, gotV, "target pointer must be passed through unchanged")
	require.ErrorIs(t, err, sentinel, "error must be returned verbatim")
}
