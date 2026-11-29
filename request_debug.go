package resty

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// curlBodyTruncateLimit is the maximum number of request-body bytes rendered
// inline in the curl command output. Larger bodies SHOULD be truncated and
// annotated with the "... (truncated, total N bytes)" marker (13-obs §5.1).
const curlBodyTruncateLimit = 4096

// redactedPlaceholder replaces the value of a sensitive header in debug
// output (13-obs §2.5).
const redactedPlaceholder = "<redacted>"

// sensitiveHeaders lists the header names, matched case-insensitively, whose
// values MUST be replaced with redactedPlaceholder in the curl output and in
// V(1) request details (13-obs §2.5).
var sensitiveHeaders = map[string]struct{}{
	"authorization":       {},
	"cookie":              {},
	"set-cookie":          {},
	"x-api-key":           {},
	"x-auth-token":        {},
	"proxy-authorization": {},
}

// SetDebug enables or disables debug output for this request (11-api §3.8):
// request/response header and body summaries are printed to the Client's
// logger at V(1), and debug mode implies the equivalent curl command output
// (13-obs §5.3 "自动启用 EnableCurlOutput"). The request-level flag overrides
// the client-level Client.SetDebug (13-obs §5.3). The setter only records the
// switch; the engine consumes it on every attempt (middleware.go, M3-05).
func (r *Request) SetDebug(enabled bool) *Request {
	r.debug = enabled
	return r
}

// EnableCurlOutput prints the equivalent curl command for this request, so
// it can be copied for debugging (11-api §3.8). The command is printed to
// the Client's logger at V(1) (13-obs §5.1); sensitive headers such as
// Authorization MUST be redacted to a placeholder. The setter only records
// the switch; the engine consumes it on every attempt (middleware.go,
// M3-05).
func (r *Request) EnableCurlOutput() *Request {
	r.curlOutput = true
	return r
}

// formatCurlCommand renders the equivalent curl command of a built request
// (13-obs §5.1), for example:
//
//	curl -X POST 'https://api.example.com/users' \
//	  -H 'Content-Type: application/json' \
//	  -H 'Authorization: <redacted>' \
//	  -d '{"name":"Alice","email":"alice@example.com"}'
//
// raw is the native request finalized by the engine (final URL with query,
// merged headers and cookies); body carries the encoded request-body bytes —
// pass nil for an absent or streaming body, which renders without a -d flag.
// Formatting rules (13-obs §5.1/§2.5):
//
//   - Sensitive header values (sensitiveHeaders) are replaced with
//     "<redacted>".
//   - A body larger than curlBodyTruncateLimit bytes is truncated with the
//     "... (truncated, total N bytes)" marker.
//   - URL, header and body arguments are single-quoted for shell-safe
//     copy-and-paste (embedded single quotes use the POSIX close-escape-
//     reopen sequence).
//   - Headers are emitted in sorted-key order so the output is deterministic.
//
// It returns "" when raw is nil. This is a cold-path helper (roadmap §9.1:
// debug/curl output MAY use fmt/strings.Builder freely), called by the
// middleware wiring (M3-05) only when debug or curl output is enabled; it
// performs no logging itself.
func formatCurlCommand(raw *http.Request, body []byte) string {
	if raw == nil {
		return ""
	}

	method := raw.Method
	if method == "" {
		// http.NewRequest always sets Method; a hand-built request may not
		// (net/http treats "" as GET on the wire, so mirror that).
		method = http.MethodGet
	}
	urlStr := ""
	if raw.URL != nil {
		urlStr = raw.URL.String()
	}

	var b strings.Builder
	b.WriteString("curl -X ")
	b.WriteString(method)
	b.WriteString(" ")
	b.WriteString(shellQuote(urlStr))

	// Sorted keys: http.Header is a map, and the V(1) output (as well as the
	// T-178 style assertions) must be deterministic across runs.
	keys := make([]string, 0, len(raw.Header))
	for k := range raw.Header {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		for _, v := range raw.Header[k] {
			b.WriteString(" \\\n  -H ")
			b.WriteString(shellQuote(k + ": " + redactHeader(k, v)))
		}
	}

	if len(body) > 0 {
		payload := string(body)
		if len(body) > curlBodyTruncateLimit {
			payload = payload[:curlBodyTruncateLimit] +
				"... (truncated, total " + strconv.Itoa(len(body)) + " bytes)"
		}
		b.WriteString(" \\\n  -d ")
		b.WriteString(shellQuote(payload))
	}
	return b.String()
}

// redactHeader returns the display value of a header: sensitive headers
// (13-obs §2.5 sensitiveHeaders) are replaced with redactedPlaceholder, all
// others pass through unchanged.
func redactHeader(key, value string) string {
	if _, ok := sensitiveHeaders[strings.ToLower(key)]; ok {
		return redactedPlaceholder
	}
	return value
}

// shellQuote wraps s in single quotes for POSIX shells (13-obs §5.1 "单引号
// 包裹 URL 和 Header 值"). An embedded single quote cannot be escaped inside
// a single-quoted string, so it is rendered with the standard close-quote,
// backslash-escaped quote, reopen sequence — the curl-copy-safe form.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
