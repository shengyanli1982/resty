package resty

import (
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// This file covers Client-level codec registration end to end over real
// requests (14-testing §3.2.3 T-119~T-121; 11-api §2.4). Registry-level
// routing cases live in codec_registry_test.go.

// TestCodec_SetEncoder_NewContentType is T-119 (14-testing §3.2.3; 11-api
// §2.4): registering an encoder for a new content type must route request
// bodies with that Content-Type through the registered encoder.
func TestCodec_SetEncoder_NewContentType(t *testing.T) {
	type xmlPayload struct{ Item string }
	want := xmlPayload{Item: "book"}
	encoded := []byte("<xmlPayload><Item>book</Item></xmlPayload>")

	var gotBody atomic.Value
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotBody.Store(string(b))
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
	})

	var calls atomic.Int32
	var gotV atomic.Value
	c := newTestClient(t, srv)
	c.SetEncoder("application/xml", EncoderFunc(func(w io.Writer, v any) error {
		calls.Add(1)
		gotV.Store(v)
		_, err := w.Write(encoded)
		return err
	}))

	resp, err := c.R().
		SetHeader("Content-Type", "application/xml").
		SetBody(want).
		Post("/")

	require.NoError(t, err)
	require.True(t, resp.IsSuccess())
	require.Equal(t, int32(1), calls.Load(), "the registered XML encoder must be used")
	require.Equal(t, want, gotV.Load(), "encoder must receive the SetBody value")
	require.Equal(t, string(encoded), gotBody.Load(), "server must receive the custom encoder's bytes")
}

// TestCodec_SetDecoder_NewContentType is T-120 (14-testing §3.2.3; 11-api
// §2.4): registering a decoder for a new content type must route responses
// with that Content-Type through the registered decoder when SetResult is
// used.
func TestCodec_SetDecoder_NewContentType(t *testing.T) {
	type xmlResult struct{ Item string }
	const serverBody = "<xmlResult><Item>book</Item></xmlResult>"

	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(serverBody))
	})

	var calls atomic.Int32
	var gotV atomic.Value
	var gotData atomic.Value
	c := newTestClient(t, srv)
	c.SetDecoder("application/xml", DecoderFunc(func(r io.Reader, v any) error {
		calls.Add(1)
		gotV.Store(v)
		data, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		gotData.Store(string(data))
		if ptr, ok := v.(*xmlResult); ok {
			ptr.Item = "book"
		}
		return nil
	}))

	var res xmlResult
	resp, err := c.R().SetResult(&res).Get("/")

	require.NoError(t, err)
	require.True(t, resp.IsSuccess())
	require.Equal(t, int32(1), calls.Load(), "the registered XML decoder must be used")
	require.Same(t, &res, gotV.Load(), "decoder must receive the SetResult target pointer")
	require.Equal(t, serverBody, gotData.Load(), "decoder must read the buffered response body")
	require.Equal(t, "book", res.Item, "decoded value must be visible via the target pointer")
}

// TestCodec_OverrideBuiltin_JSON is T-121 (14-testing §3.2.3; 11-api §2.4:
// same key registered later overrides the earlier one): a custom encoder
// registered for "application/json" must replace the built-in JSON encoder.
func TestCodec_OverrideBuiltin_JSON(t *testing.T) {
	const customOut = `{"from":"custom-encoder"}`

	var gotBody atomic.Value
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotBody.Store(string(b))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
	})

	var calls atomic.Int32
	c := newTestClient(t, srv)
	c.SetEncoder("application/json", EncoderFunc(func(w io.Writer, v any) error {
		calls.Add(1)
		_, err := io.WriteString(w, customOut)
		return err
	}))

	resp, err := c.R().
		SetHeader("Content-Type", "application/json").
		SetBody(map[string]string{"a": "b"}).
		Post("/")

	require.NoError(t, err)
	require.True(t, resp.IsSuccess())
	require.Equal(t, int32(1), calls.Load(), "custom encoder must override the built-in one")
	require.Equal(t, customOut, gotBody.Load(), "server must receive the custom bytes, not built-in JSON output")
}

// ---------------------------------------------------------------------------
// M3-G coverage wave (cov* prefix): the frozen post-Build no-op arm of the
// codec registration setters (hook spec §6.1.3 v1 convention, D-27).
// ---------------------------------------------------------------------------

// covMarkerEncoder is a distinctively typed Encoder proving that a post-Build
// registration never replaced an existing registry entry.
type covMarkerEncoder struct{}

// Encode implements Encoder; it MUST never run in these tests.
func (covMarkerEncoder) Encode(io.Writer, any) error {
	return io.ErrClosedPipe
}

// covMarkerDecoder is the Decoder counterpart of covMarkerEncoder.
type covMarkerDecoder struct{}

// Decode implements Decoder; it MUST never run in these tests.
func (covMarkerDecoder) Decode(io.Reader, any) error {
	return io.ErrClosedPipe
}

// TestCovCodec_SetEncoderDecoder_AfterBuild_NoOp covers client_codec.go
// SetEncoder/SetDecoder frozen no-op branches (A5: the registry is read-only
// at runtime; D-27: a late registration is silently ignored and records NO
// c.err — the §6.1.3 exception channel routes only HK-007).
func TestCovCodec_SetEncoderDecoder_AfterBuild_NoOp(t *testing.T) {
	c := New()
	require.NoError(t, c.Build())

	assert.Same(t, c, c.SetEncoder("application/xml", covMarkerEncoder{}),
		"SetEncoder MUST keep chaining after Build")
	assert.Same(t, c, c.SetDecoder("application/xml", covMarkerDecoder{}),
		"SetDecoder MUST keep chaining after Build")
	assert.NotContains(t, c.encoders, "application/xml",
		"post-Build registration MUST NOT add a new key")
	assert.NotContains(t, c.decoders, "application/xml")

	// Even the existing built-in key is untouchable after the freeze.
	c.SetEncoder("application/json", covMarkerEncoder{})
	c.SetDecoder("application/json", covMarkerDecoder{})
	_, encReplaced := c.encoders["application/json"].(covMarkerEncoder)
	_, decReplaced := c.decoders["application/json"].(covMarkerDecoder)
	assert.False(t, encReplaced, "the frozen registry MUST NOT replace the built-in JSON encoder")
	assert.False(t, decReplaced, "the frozen registry MUST NOT replace the built-in JSON decoder")

	assert.NoError(t, c.Build(), "the codec no-op MUST NOT record a deferred error (D-27)")
}

// ccdCountNilIgnored counts the V(1) "resty: nil hook ignored" lines recorded
// by the sink (logNilHook reuse — the codec registration nil policy of P2-3).
func ccdCountNilIgnored(sink *m211LogSink) int {
	n := 0
	for _, e := range sink.snapshotEntries() {
		if e.level == 1 && e.msg == "resty: nil hook ignored" {
			n++
		}
	}
	return n
}

// TestCodec_SetEncoder_NilIgnored is the P2-3 regression (L5 code-quality
// report P2-3): SetEncoder(nil) MUST be ignored with a V(1) log — aligned
// with the hook-registration nil policy (hook spec §6.1.1) — instead of
// storing a nil codec that later explodes at request time as a confusing
// *CodecError{Panicked:true} nil dereference. An existing registration under
// the same key survives the ignored call, and a would-be registration typo
// surfaces as a plain registry-miss *CodecError (NotFound), never a panic.
func TestCodec_SetEncoder_NilIgnored(t *testing.T) {
	sink := &m211LogSink{}
	c := New()
	c.SetLogger(logr.New(sink))

	builtIn := c.encoders["application/json"]
	require.NotNil(t, builtIn, "the built-in JSON encoder is registered by New (T-93)")

	assert.Same(t, c, c.SetEncoder("application/json", nil), "the setter keeps chaining")
	assert.Equal(t, builtIn, c.encoders["application/json"],
		"the nil call is ignored — the built-in encoder MUST survive (P2-3)")

	c.SetEncoder("text/csv", nil)
	_, exists := c.encoders["text/csv"]
	assert.False(t, exists, "a nil encoder MUST NOT enter the registry")

	assert.Equal(t, 2, ccdCountNilIgnored(sink),
		"each ignored nil registration emits one V(1) log line (hook spec §6.1.1 policy)")
	assert.Zero(t, sink.countErrors(), "the nil policy logs at V(1), never Error")

	// The typo surfaces as a plain registry miss — NotFound, never Panicked.
	enc, cerr := lookupEncoder(c.encoders, "text/csv")
	assert.Nil(t, enc)
	var ce *CodecError
	require.ErrorAs(t, cerr, &ce)
	assert.True(t, ce.NotFound, "the miss is a registry miss (C3)")
	assert.False(t, ce.Panicked, "a nil codec never reaches the request phase (P2-3)")
	assert.ErrorIs(t, cerr, ErrEncoderNotFound)
}

// TestCodec_SetDecoder_NilIgnored is the decode-side twin of the P2-3
// regression: SetDecoder(nil) MUST be ignored with a V(1) log, keeping the
// built-in JSON decoder intact and turning a would-be registration into a
// plain registry-miss *CodecError.
func TestCodec_SetDecoder_NilIgnored(t *testing.T) {
	sink := &m211LogSink{}
	c := New()
	c.SetLogger(logr.New(sink))

	builtIn := c.decoders["application/json"]
	require.NotNil(t, builtIn, "the built-in JSON decoder is registered by New (T-93)")

	assert.Same(t, c, c.SetDecoder("application/json", nil))
	assert.Equal(t, builtIn, c.decoders["application/json"],
		"the nil call is ignored — the built-in decoder MUST survive (P2-3)")

	c.SetDecoder("text/csv", nil)
	_, exists := c.decoders["text/csv"]
	assert.False(t, exists, "a nil decoder MUST NOT enter the registry")

	assert.Equal(t, 2, ccdCountNilIgnored(sink),
		"each ignored nil registration emits one V(1) log line")
	assert.Zero(t, sink.countErrors())

	dec, cerr := lookupDecoder(c.decoders, "text/csv")
	assert.Nil(t, dec)
	var ce *CodecError
	require.ErrorAs(t, cerr, &ce)
	assert.True(t, ce.NotFound)
	assert.False(t, ce.Panicked, "a nil codec never reaches the response phase (P2-3)")
	assert.ErrorIs(t, cerr, ErrDecoderNotFound)
}

// ---------------------------------------------------------------------------
// F-C coverage: registration-key normalization. SetEncoder/SetDecoder
// lowercase the key before entering the registry (user-adjudicated fix for
// the O1 fast-path dual-lookup UB: a non-canonical key previously created a
// second table entry that only the raw exact-match probe could hit — an
// accidental byte-for-byte collision, never a routable registration).
// ---------------------------------------------------------------------------

// fccMarkerEncoder is a comparable Encoder used only for identity assertions
// in the F-C tests; Encode MUST never run there.
type fccMarkerEncoder struct{ tag int }

// Encode implements Encoder; it exists only to satisfy the interface.
func (fccMarkerEncoder) Encode(io.Writer, any) error {
	return io.ErrClosedPipe
}

// fccMarkerDecoder is the Decoder counterpart of fccMarkerEncoder.
type fccMarkerDecoder struct{ tag int }

// Decode implements Decoder; it exists only to satisfy the interface.
func (fccMarkerDecoder) Decode(io.Reader, any) error {
	return io.ErrClosedPipe
}

// TestCodec_SetEncoderDecoder_NormalizedRegistrationKey pins F-C: a
// non-canonical registration key ("APPLICATION/XML") is lowercased at the
// setter, so the registry holds exactly one canonical entry and both lookup
// entrances hit it reliably — the raw exact-match probe when the wire value
// is already the canonical form (allocation-free fast path), and the
// normalized mime.ParseMediaType route when it is not ("Application/XML").
func TestCodec_SetEncoderDecoder_NormalizedRegistrationKey(t *testing.T) {
	c := New()
	c.SetEncoder("APPLICATION/XML", fccMarkerEncoder{tag: 1})
	c.SetDecoder("APPLICATION/XML", fccMarkerDecoder{tag: 1})

	require.Contains(t, c.encoders, "application/xml",
		"F-C: the registration key MUST be stored lowercased")
	require.NotContains(t, c.encoders, "APPLICATION/XML",
		"F-C: no non-canonical table entry may remain")
	require.Contains(t, c.decoders, "application/xml")
	require.NotContains(t, c.decoders, "APPLICATION/XML")

	// Encode direction — wire value in canonical form: raw-probe direct hit.
	enc, ce := lookupEncoder(c.encoders, "application/xml")
	require.Nil(t, ce, "the canonical wire form must hit (raw probe)")
	require.Equal(t, fccMarkerEncoder{tag: 1}, enc)

	// Encode direction — wire value in the registered original casing:
	// raw probe misses, the normalized codecKey route must hit.
	enc, ce = lookupEncoder(c.encoders, "Application/XML")
	require.Nil(t, ce, "the mixed-case wire form must hit (normalized route)")
	require.Equal(t, fccMarkerEncoder{tag: 1}, enc)

	// Decode direction — both entrances, same expectations.
	dec, ce := lookupDecoder(c.decoders, "application/xml")
	require.Nil(t, ce, "the canonical wire form must hit (raw probe)")
	require.Equal(t, fccMarkerDecoder{tag: 1}, dec)

	dec, ce = lookupDecoder(c.decoders, "Application/XML")
	require.Nil(t, ce, "the mixed-case wire form must hit (normalized route)")
	require.Equal(t, fccMarkerDecoder{tag: 1}, dec)

	// The raw-probe entrance must stay allocation-free now that every key is
	// lowercase (O1 fast path, same redline as TestCodec_ExactMatchFastPath).
	if avg := testing.AllocsPerRun(1000, func() {
		_, _ = lookupEncoder(c.encoders, "application/xml")
	}); avg != 0 {
		t.Errorf("lookupEncoder normalized-key fast path allocated %.2f allocs/op, want 0 (O1)", avg)
	}
}

// TestCodec_SetEncoderDecoder_NormalizedOverrideKey pins the override
// interaction under normalization: the override probe and the table write
// use the same lowercased key, so casing variants collapse onto one entry —
// a later registration under any case variant replaces the earlier one
// (last wins, single table entry, no unreachable duplicate).
func TestCodec_SetEncoderDecoder_NormalizedOverrideKey(t *testing.T) {
	c := New()
	c.SetEncoder("APPLICATION/XML", fccMarkerEncoder{tag: 1})
	c.SetEncoder("application/xml", fccMarkerEncoder{tag: 2})
	c.SetDecoder("APPLICATION/XML", fccMarkerDecoder{tag: 1})
	c.SetDecoder("application/xml", fccMarkerDecoder{tag: 2})

	require.Equal(t, fccMarkerEncoder{tag: 2}, c.encoders["application/xml"],
		"case variants MUST collapse onto one entry — last registration wins")
	require.Equal(t, fccMarkerDecoder{tag: 2}, c.decoders["application/xml"])
	require.NotContains(t, c.encoders, "APPLICATION/XML")
	require.NotContains(t, c.decoders, "APPLICATION/XML")
}
