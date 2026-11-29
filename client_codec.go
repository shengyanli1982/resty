package resty

// SetEncoder registers enc as the Encoder for contentType (CFG-004 /
// HK-008), replacing any encoder previously registered under the same key
// (last registration wins — e.g. overriding the built-in JSON encoder,
// T-121).
//
// contentType MUST be the canonical lowercase MIME primary type without
// parameters, such as "application/json" (11-api §2.4). The engine routes by
// strictly parsing the wire Content-Type with mime.ParseMediaType,
// lowercasing the result and matching it exactly against the registry keys
// (routing rules C1/C2 via lookupEncoder), so a non-canonical registration
// key can never be hit.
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
func (c *Client) SetEncoder(contentType string, enc Encoder) *Client {
	if c.built {
		return c // frozen: post-Build registration does not take effect
	}
	c.encoders[contentType] = enc
	return c
}

// SetDecoder registers dec as the Decoder for contentType (CFG-004 /
// HK-009), replacing any decoder previously registered under the same key
// (last registration wins).
//
// contentType MUST be the canonical lowercase MIME primary type without
// parameters (11-api §2.4); response Content-Type values are normalized the
// same way before the exact-match lookup (routing rules C1/C2 via
// lookupDecoder), so "application/json; charset=utf-8" and
// "Application/JSON" responses both hit the "application/json" registration
// (T-122/T-123).
//
// Registration belongs to the construction phase and the registry is
// read-only at runtime (A5): registration MUST complete before the first
// request / Build — afterwards this setter is a silent no-op (hook spec
// §6.1.3 v1 convention, D-27; no c.err is recorded). Per A7 the setter
// performs no validation; a response whose Content-Type misses the registry
// short-circuits with a *CodecError (C4) — a registry miss is never
// silently skipped.
func (c *Client) SetDecoder(contentType string, dec Decoder) *Client {
	if c.built {
		return c // frozen: post-Build registration does not take effect
	}
	c.decoders[contentType] = dec
	return c
}
