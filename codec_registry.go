package resty

import (
	"mime"
	"strings"
)

// codecKey normalizes a Content-Type value into a registry routing key:
// mime.ParseMediaType strictly parses it and strips parameters such as
// "; charset=utf-8" (C1), and strings.ToLower enforces case-insensitive
// exact matching (C2). ok is false when contentType is not a syntactically
// valid media type (including the empty string and malformed parameters);
// callers MUST then short-circuit with a NotFound *CodecError instead of
// silently falling back to another codec.
func codecKey(contentType string) (key string, ok bool) {
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return "", false
	}
	return strings.ToLower(mediaType), true
}

// lookupEncoder returns the Encoder registered for contentType in m
// (internal contract C-02; pure function, m is read-only).
//
// Routing follows 11-api-design §6 C1-C3: contentType is strictly parsed
// with mime.ParseMediaType, lowercased, and matched exactly against the
// registry keys. An unparsable contentType or a registry miss returns a
// nil Encoder and *CodecError{Op: "encode", NotFound: true} wrapping
// ErrEncoderNotFound — which also matches the generic ErrCodecNotFound
// through errors.Is (error.go umbrella) — so the request pipeline
// short-circuits; silent degradation is forbidden. ContentType carries the
// normalized lookup key, or the raw input when parsing failed (debugging
// context).
//
// Allocation profile (O1, batch D): registry keys are canonical lowercase
// parameter-free strings, so a raw exact-match probe hits the same map entry
// the parsed lookup would and returns allocation-free. Only the fallback
// normalization pays mime.ParseMediaType's internal parameter map (stdlib
// behavior, document semantics take priority per plan M1-04).
func lookupEncoder(m map[string]Encoder, contentType string) (Encoder, *CodecError) {
	// Fast path: canonical contentType (the overwhelmingly common wire form,
	// e.g. "application/json") skips ParseMediaType entirely. Semantics are
	// identical to the parsed route — same map, same key.
	if enc, found := m[contentType]; found {
		return enc, nil
	}
	key, ok := codecKey(contentType)
	if ok {
		if enc, found := m[key]; found {
			return enc, nil
		}
	} else {
		key = contentType
	}
	return nil, &CodecError{
		Op:          "encode",
		ContentType: key,
		NotFound:    true,
		Err:         ErrEncoderNotFound,
	}
}

// lookupDecoder returns the Decoder registered for contentType in m
// (internal contract C-02; pure function, m is read-only).
//
// Routing follows 11-api-design §6 C1/C2/C4: same normalization as
// lookupEncoder, but a miss returns *CodecError{Op: "decode",
// NotFound: true} wrapping ErrDecoderNotFound — which also matches the
// generic ErrCodecNotFound through errors.Is (error.go umbrella). Silently
// skipping the decode step is forbidden (unlike go-resty v3's readAll
// fallback) so callers can always distinguish "no decoder registered" from
// "decode failed".
func lookupDecoder(m map[string]Decoder, contentType string) (Decoder, *CodecError) {
	// Fast path: canonical contentType (the overwhelmingly common wire form,
	// e.g. "application/json") skips ParseMediaType entirely. Semantics are
	// identical to the parsed route — same map, same key (see lookupEncoder).
	if dec, found := m[contentType]; found {
		return dec, nil
	}
	key, ok := codecKey(contentType)
	if ok {
		if dec, found := m[key]; found {
			return dec, nil
		}
	} else {
		key = contentType
	}
	return nil, &CodecError{
		Op:          "decode",
		ContentType: key,
		NotFound:    true,
		Err:         ErrDecoderNotFound,
	}
}
