package resty

import (
	"io"
	"net/url"
)

// SetBody sets the request body, inferring the handling strategy from the
// dynamic type of v (11-api-design.md §3.2):
//
//   - io.Reader: streaming body, non-replayable; identical semantics to
//     SetBodyStream (the engine disables retries for this request).
//   - []byte / string: raw bytes passed through verbatim; no Codec lookup
//     and no automatic Content-Type (14-testing T-104/T-105).
//   - any other type (struct / map / ...): stored as-is; the engine
//     middleware routes it to the Encoder registered for the request
//     Content-Type at execution time, defaulting to application/json
//     (14-testing T-103). This method never encodes.
//
// SetBody replaces any previously configured body representation, so the
// last call always wins. Like all setters it returns the receiver for
// chaining and never fails; validation is deferred to Execute/Build
// (roadmap §9.17).
func (r *Request) SetBody(v any) *Request {
	switch b := v.(type) {
	case io.Reader:
		return r.SetBodyStream(b)
	case []byte:
		r.body, r.bodyStream, r.isBodyStream = nil, nil, false
		r.bodyBytes = b
	case string:
		r.body, r.bodyStream, r.isBodyStream = nil, nil, false
		r.bodyBytes = []byte(b)
	default:
		r.bodyBytes, r.bodyStream, r.isBodyStream = nil, nil, false
		r.body = v
	}
	return r
}

// SetJSONBody stores v as the request body and marks the request as JSON so
// the engine routes v to the JSON Encoder at execution time
// (11-api-design.md §3.2). The actual encoding happens in the middleware,
// not here; v is never type-inferred, so even []byte or string values are
// JSON-encoded (the "force application/json" semantics).
//
// The Content-Type is recorded as application/json when the user has not
// set one explicitly — a value installed automatically by an earlier body
// setter (SetFormData*, or an earlier SetJSONBody) is replaced, so
// switching the body representation in a chain keeps the declared type
// consistent with the actual encoding (P2-6: SetFormData(...).SetJSONBody(v)
// sends JSON as JSON instead of failing the encoder lookup under the stale
// form type). An explicit SetHeader/AddHeader/SetHeaders("Content-Type",
// ...) always wins and is never overwritten (provenance tracked via the
// pending autoContentType field). The value defers into that request-level
// field — the header map is built at merge time — keeping the setter free
// of the make(http.Header) allocation (C2, ERC3; roadmap §9.2).
func (r *Request) SetJSONBody(v any) *Request {
	r.bodyBytes, r.bodyStream, r.isBodyStream = nil, nil, false
	r.body = v

	// P2-6 precedence: no Content-Type yet → install the automatic JSON
	// type; an automatic value from a previous body setter → replace it; an
	// explicit user value → leave it untouched. A value in r.header is
	// always explicit here (or engine-resolved, encodeBody's T-139
	// write-back): the automatic one only ever lives in the pending field,
	// so the empty-header check alone decides (C2).
	if r.header.Get("Content-Type") == "" {
		r.autoContentType = "application/json"
	}
	return r
}

// SetFormData encodes data as application/x-www-form-urlencoded and stores
// the result as the request body (11-api-design.md §3.2, 14-testing T-107).
//
// The form path is a dedicated route that bypasses the Codec registry
// entirely (roadmap §9.16: built-in codecs are JSON-only), so the encoding
// happens immediately, in this method. Keys are sorted by url.Values.Encode,
// which makes the encoded body deterministic across retry replays.
func (r *Request) SetFormData(data map[string]string) *Request {
	values := make(url.Values, len(data))
	for k, v := range data {
		values.Set(k, v)
	}
	return r.SetFormDataFromValues(values)
}

// SetFormDataFromValues encodes data as application/x-www-form-urlencoded
// and stores the result as the request body (11-api-design.md §3.2). Like
// SetFormData it bypasses the Codec registry (roadmap §9.16) and supports
// multi-value keys.
//
// The bodyBytes are unconditionally urlencoded, so the Content-Type is
// recorded as well whenever no explicit user value is on record — including
// overwriting an automatic value left by an earlier body setter, so
// representation switches in a chain keep the declared type consistent with
// the actual encoding (P2-6). An explicit SetHeader/AddHeader/
// SetHeaders("Content-Type", ...) wins and is NOT overwritten: the user
// deliberately declared a different type for the form-encoded bytes
// (provenance tracked via the pending autoContentType field). The value
// defers into that request-level field — the header map is built at merge
// time — mirroring SetJSONBody's allocation-free setter path (C2, ERC3;
// roadmap §9.2).
func (r *Request) SetFormDataFromValues(data url.Values) *Request {
	r.body, r.bodyStream, r.isBodyStream = nil, nil, false
	r.bodyBytes = []byte(data.Encode())

	// P2-6 precedence: mirrors SetJSONBody — automatic values are replaced,
	// explicit user values are left untouched (C2: deferred pending field).
	if r.header.Get("Content-Type") == "" {
		r.autoContentType = "application/x-www-form-urlencoded"
	}
	return r
}

// SetBodyStream sets a streaming, non-replayable request body
// (11-api-design.md §3.2). The engine sends the stream as-is without
// buffering and cannot replay it, so retries are disabled for this request:
// when a positive retry count is configured, execution short-circuits with
// ErrBodyStreamNoRetry instead of silently sending an empty body (checked
// by the retry engine, retry.go).
//
// Resource responsibility transfer: once an attempt starts, close ownership
// of reader passes to the engine — after the build the stream IS
// httpReq.Body, which net/http closes on every completion/abort path, and a
// pre-RoundTrip short-circuit closes it as well (closePendingRequestBody
// before the build, httpReq.Body.Close() after it; hook spec §5.4.3) when
// reader implements io.Closer. The caller MUST NOT close or reuse reader on
// these paths. Exception: short-circuits before any attempt (a closed
// client → ErrClientClosed, retries configured → ErrBodyStreamNoRetry)
// never touch the stream — the caller keeps ownership and SHOULD close it.
func (r *Request) SetBodyStream(reader io.Reader) *Request {
	r.body, r.bodyBytes = nil, nil
	r.bodyStream = reader
	r.isBodyStream = true
	return r
}
