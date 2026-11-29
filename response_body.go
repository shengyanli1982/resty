package resty

import (
	"bytes"
	"io"
)

// String returns the buffered response body as a string (11-api §4.2). In
// streaming mode (SetDoNotParseResponse(true)) the engine does not buffer
// the body, so String returns "" — callers MUST NOT rely on it there and
// should consume RawBody instead. The conversion uses the standard string(b)
// copy, never unsafe (12-perf §6). String is nil-safe (A2).
func (resp *Response) String() string {
	if resp == nil {
		return ""
	}
	return string(resp.body)
}

// Bytes returns the buffered response body bytes (11-api §4.2). The slice is
// a read-only view owned by the Response: callers MUST NOT modify it (A4).
// It returns nil in streaming mode, where the body is not buffered, and for
// a nil Response (A2).
func (resp *Response) Bytes() []byte {
	if resp == nil {
		return nil
	}
	return resp.body
}

// Body returns a read-only io.Reader over the buffered body bytes (a
// bytes.Reader wrapper, 11-api §4.2). It is distinct from RawBody: Body
// reads the in-memory buffer and is safe in buffered mode only — in
// streaming mode the buffer is empty, so it reads as EOF. It returns nil for
// a nil Response (A2).
func (resp *Response) Body() io.Reader {
	if resp == nil {
		return nil
	}
	return bytes.NewReader(resp.body)
}

// SetBodyOverride replaces the buffered response body with b (hook spec
// §3.2.2): the sanctioned body-mutation escape hatch for HK-002
// OnAfterResponse hooks — e.g. decrypting or decompressing the payload the
// engine buffered. The HK-009 decode stage that runs after the hooks
// consumes the overridden bytes (MUST per §4.1.1 HK-002), and
// String/Bytes/Body observe them as well. Calling it on a nil *Response is
// a no-op (A2). Outside HK-002 callers SHOULD NOT use it: the Response is
// otherwise read-only (A4) and a late override desynchronizes it from the
// already-completed decode stage.
func (resp *Response) SetBodyOverride(b []byte) {
	if resp == nil {
		return
	}
	resp.body = b
}

// Truncated reports whether the buffered body was cut short by the client's
// SetResponseBodyLimit (hook spec §5.3 "超限截断并置 resp.Truncated() ==
// true", T-101). It returns false when no limit is configured, when the
// body fit within the limit, in streaming mode (nothing is buffered) and on
// a nil Response (A2).
func (resp *Response) Truncated() bool {
	if resp == nil {
		return false
	}
	return resp.truncated
}

// RawBody returns the raw *http.Response.Body (11-api §4.2). Its lifecycle
// depends on the mode:
//
//   - Streaming mode (SetDoNotParseResponse(true)): the engine neither
//     buffers nor closes the body. Ownership transfers to the caller, who
//     MUST close the returned io.ReadCloser (typically via defer) when done
//     reading; failing to close leaks the underlying connection (04-conv
//     F08: responsibility transfer MUST be documented; roadmap §9.9).
//   - Buffered mode (default): the engine already drained and closed the
//     body at a single defer point, so RawBody returns a closed
//     ReadCloser. Reads fail with the stdlib client-side closed-body error
//     ("http: read on closed response body" — net/http's unexported
//     errReadOnClosedResBody, which is NOT http.ErrBodyReadAfterClose and
//     matches no exported sentinel); use String/Bytes/Body to access the
//     buffered content instead.
//
// RawBody returns nil when the response or its underlying *http.Response is
// nil (A2).
func (resp *Response) RawBody() io.ReadCloser {
	if resp == nil || resp.rawResponse == nil {
		return nil
	}
	return resp.rawResponse.Body
}

// SetDoNotParseResponse enables or disables streaming mode for this request
// (11-api §3.8, 04-conv F08): when disable is true the engine does not
// buffer the response body, does not close it, and does not decode it.
//
// In streaming mode the caller obtains the raw io.ReadCloser via
// (*Response).RawBody and MUST close it when done — body-close
// responsibility transfers from the engine to the caller. Callers MUST NOT
// rely on (*Response).String/Bytes/Result in this mode; they are all zero
// values because nothing was buffered or decoded.
func (r *Request) SetDoNotParseResponse(disable bool) *Request {
	r.doNotParseResponse = disable
	return r
}
