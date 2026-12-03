package resty

import (
	"strings"
)

// SetEncoder registers enc as the Encoder for contentType (CFG-004 /
// HK-008), replacing any encoder previously registered under the same key
// (last registration wins — e.g. overriding the built-in JSON encoder,
// T-121).
//
// contentType is normalized with strings.ToLower before entering the
// registry (F-C), so a non-canonical casing such as "APPLICATION/JSON" is
// auto-corrected onto the "application/json" entry instead of creating a
// duplicate key that only the raw exact-match probe could accidentally hit;
// the canonical lowercase MIME primary type without parameters, such as
// "application/json" (11-api §2.4), remains the recommended form. The
// engine routes by probing the raw wire Content-Type for an exact match (O1
// fast path) and, failing that, strictly parsing it with
// mime.ParseMediaType, lowercasing the result and matching it exactly
// against the registry keys (routing rules C1/C2 via lookupEncoder) — both
// entrances reliably hit a registration made under any case variant.
//
// Registration belongs to the construction phase and the registry is
// read-only at runtime (A5): registration MUST complete before the first
// request / Build — afterwards this setter is a silent no-op (hook spec
// §6.1.3 v1 convention, D-27; no c.err is recorded, the §6.1.3 exception
// row routes only HK-007 through that channel). Registering concurrently
// with in-flight requests is a data race. Per A7 the setter performs no
// validation; an unparsable or unregistered request Content-Type
// short-circuits at lookup time with a *CodecError (C3), never with a
// silent fallback.
//
// A same-key override — including one replacing the built-in JSON encoder
// — emits a single V(2) trace log line (T-38, 13-obs §2.2) carrying
// content_type and hook_id. A nil enc is ignored with a V(1) log line
// (P2-3), matching the nil policy of the hook registration APIs (hook spec
// §6.1.1): the registry never holds a nil codec, so a registration typo
// surfaces as a plain registry-miss *CodecError instead of a request-time
// nil-dereference panic.
func (c *Client) SetEncoder(contentType string, enc Encoder) *Client {
	if c.built {
		return c // frozen: post-Build registration does not take effect
	}
	if enc == nil {
		// P2-3: ignore + V(1) log, aligned with the eight hook registration
		// APIs (client_hook.go logNilHook). Storing nil would defer the
		// mistake to the request phase, where the nil Encode call panics and
		// surfaces as a confusing *CodecError{Panicked:true}.
		c.logNilHook(HookIDRequestEncoder)
		return c
	}
	// F-C: normalize the registration key so casing variants collapse onto
	// the canonical entry instead of creating a duplicate only the O1 raw
	// probe could accidentally hit.
	contentType = strings.ToLower(contentType)
	if _, overridden := c.encoders[contentType]; overridden {
		c.logCodecOverride("resty: encoder registration overridden", contentType, HookIDRequestEncoder)
	}
	c.encoders[contentType] = enc
	return c
}

// SetDecoder registers dec as the Decoder for contentType (CFG-004 /
// HK-009), replacing any decoder previously registered under the same key
// (last registration wins).
//
// contentType is normalized with strings.ToLower before entering the
// registry (F-C), so a non-canonical casing such as "Application/JSON" is
// auto-corrected onto the "application/json" entry; the canonical lowercase
// MIME primary type without parameters (11-api §2.4) remains the recommended
// form. Response Content-Type values are normalized the same way before the
// exact-match lookup (routing rules C1/C2 via lookupDecoder), so
// "application/json; charset=utf-8" and "Application/JSON" responses both
// hit the "application/json" registration (T-122/T-123).
//
// Registration belongs to the construction phase and the registry is
// read-only at runtime (A5): registration MUST complete before the first
// request / Build — afterwards this setter is a silent no-op (hook spec
// §6.1.3 v1 convention, D-27; no c.err is recorded). Per A7 the setter
// performs no validation; a response whose Content-Type misses the registry
// short-circuits with a *CodecError (C4) — a registry miss is never
// silently skipped.
//
// A same-key override — including one replacing the built-in JSON decoder
// — emits a single V(2) trace log line (T-38, 13-obs §2.2) carrying
// content_type and hook_id. A nil dec is ignored with a V(1) log line
// (P2-3), matching the nil policy of the hook registration APIs (hook spec
// §6.1.1): the registry never holds a nil codec, so a registration typo
// surfaces as a plain registry-miss *CodecError instead of a response-time
// nil-dereference panic.
func (c *Client) SetDecoder(contentType string, dec Decoder) *Client {
	if c.built {
		return c // frozen: post-Build registration does not take effect
	}
	if dec == nil {
		// P2-3: ignore + V(1) log — see the SetEncoder nil guard.
		c.logNilHook(HookIDResponseDecoder)
		return c
	}
	// F-C: normalize the registration key — see the SetEncoder guard.
	contentType = strings.ToLower(contentType)
	if _, overridden := c.decoders[contentType]; overridden {
		c.logCodecOverride("resty: decoder registration overridden", contentType, HookIDResponseDecoder)
	}
	c.decoders[contentType] = dec
	return c
}

// logCodecOverride emits the single V(2) trace line required when a
// same-key SetEncoder/SetDecoder call replaces an existing registration
// (T-38, hook spec §9.1; 13-obs §2.2 V(2) row). The message is a literal
// constant supplied by the caller and the field names come from the §2.3
// whitelist (content_type, hook_id). The level check precedes any argument
// construction (§2.4); registration is a cold construction-phase path, so
// the trace never touches the per-request hot path (G-08).
func (c *Client) logCodecOverride(msg, contentType, hookID string) {
	if c.logger.V(2).Enabled() {
		c.logger.V(2).Info(msg,
			"content_type", contentType,
			"hook_id", hookID)
	}
}
