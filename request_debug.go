package resty

import (
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// curlBodyTruncateLimit is the maximum number of request-body bytes rendered
// inline in the curl command output. Larger bodies SHOULD be truncated and
// annotated with the "... (truncated, total N bytes)" marker (13-obs §5.1).
const curlBodyTruncateLimit = 4096

// redactedPlaceholder replaces the value of a sensitive header in debug
// output (13-obs §2.5).
const redactedPlaceholder = "<redacted>"

// queryRedactedPlaceholder replaces the value of a sensitive URL query
// parameter in the curl output (13-obs §2.5: "URL Query 中的 token/key/secret
// 参数 SHOULD 值替换为 ***").
const queryRedactedPlaceholder = "***"

// sensitiveQueryKeyFragments lists the lower-cased key fragments that mark a
// URL query parameter as sensitive (13-obs §2.5): a key MATCHES when it
// contains any fragment as a case-insensitive substring — "token", "key" and
// "secret" are named by the spec, and substring matching also covers the
// compound names built from them (api_key, access_token, client_secret, ...).
var sensitiveQueryKeyFragments = []string{"token", "key", "secret"}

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
//   - URL userinfo credentials render as "<redacted>:<redacted>@" (13-obs
//     §2.5; batch-C C5) — the copy-paste command never carries the real
//     password.
//   - Sensitive URL query values — keys containing token/key/secret,
//     case-insensitive substring match (13-obs §2.5 SHOULD) — are replaced
//     with "***"; the rest of the URL renders byte-identical.
//   - A body larger than curlBodyTruncateLimit bytes is truncated at a UTF-8
//     rune boundary with the "... (truncated, total N bytes)" marker. The
//     byte slice is taken FIRST and converted to a string afterwards (P2-7),
//     so a huge buffered body never materializes a second full-size copy.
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
		urlStr = curlRedactURL(raw.URL)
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
		var payload string
		if len(body) > curlBodyTruncateLimit {
			// P2-7: slice the BYTES first, then convert — the former
			// string(body)-then-truncate order transiently duplicated the
			// whole body (a 100 MB buffer paid a 100 MB string for 4096
			// rendered bytes). The cut backs off to the nearest UTF-8 rune
			// boundary so the truncation never emits half a multi-byte
			// character.
			payload = string(body[:curlTruncateAtRuneBoundary(body, curlBodyTruncateLimit)]) +
				"... (truncated, total " + strconv.Itoa(len(body)) + " bytes)"
		} else {
			payload = string(body)
		}
		b.WriteString(" \\\n  -d ")
		b.WriteString(shellQuote(payload))
	}
	return b.String()
}

// curlTruncateAtRuneBoundary returns the largest cut <= limit such that
// body[:cut] ends on a UTF-8 rune boundary: while body[cut] is a rune
// continuation byte the rune straddles the limit, so the cut backs off. The
// scan is bounded to utf8.UTFMax steps — on invalid UTF-8 (binary bodies) a
// long run of continuation bytes stops the backoff early and the cut stays
// within 4 bytes of the limit, which is the correct trade for a debug
// rendering (P2-7). body must be longer than limit.
func curlTruncateAtRuneBoundary(body []byte, limit int) int {
	cut := limit
	for i := 0; i < utf8.UTFMax && cut > 0 && !utf8.RuneStart(body[cut]); i++ {
		cut--
	}
	return cut
}

// curlRedactURL renders u for the curl output with sensitive parts masked
// (13-obs §2.5): userinfo credentials are replaced whole with the
// "<redacted>:<redacted>@" pair (redactedURLString; batch-C C5), and query
// values whose key contains token/key/secret (case-insensitive substring
// match, SHOULD) render as "***". Only RawQuery is ever rewritten in place,
// and only when a sensitive key is actually present, so every other byte of
// the URL — including the original query encoding and parameter order of
// non-sensitive pairs — survives verbatim for copy-and-paste fidelity. The
// request's own URL is never mutated (display-only redaction, D-33 style).
func curlRedactURL(u *url.URL) string {
	if u.RawQuery == "" {
		return redactedURLString(u)
	}
	redacted := redactQueryValues(u.RawQuery)
	if redacted == u.RawQuery {
		return redactedURLString(u)
	}
	shallow := *u
	shallow.RawQuery = redacted
	return redactedURLString(&shallow)
}

// redactedURLString renders u for display with any userinfo credentials
// replaced by the whole-value "<redacted>:<redacted>" pair (13-obs §2.5 —
// the header and query redaction alone left URL userinfo as a bypass into
// the V(1) log lines, the final-failure Error line and the curl artifact;
// batch-C C5). The URL is reassembled from a shallow copy with User dropped
// because routing the placeholder through url.UserPassword would percent-
// escape its angle brackets ("%3Credacted%3E"), breaking the literal
// "<redacted>" caliber of §2.5. Display-only: u itself is never mutated, and
// a userinfo-free URL renders byte-identical to u.String().
func redactedURLString(u *url.URL) string {
	if u.User == nil {
		return u.String()
	}
	shallow := *u
	shallow.User = nil
	// shallow.String() renders the full URL minus the userinfo; splice the
	// redacted pair back in right after the "scheme://" authority prefix.
	prefix := u.Scheme + "://"
	return prefix + redactedPlaceholder + ":" + redactedPlaceholder + "@" +
		strings.TrimPrefix(shallow.String(), prefix)
}

// redactQueryValues replaces the value of every sensitive "key=value" pair
// in rawQuery with queryRedactedPlaceholder, scanning pair by pair so the
// untouched pairs keep their original bytes (no url.Values round trip: that
// would re-sort and re-encode the whole query). A key matches when its
// unescaped, lower-cased form contains a sensitiveQueryKeyFragments entry;
// pairs without "=" carry no value and are left alone.
func redactQueryValues(rawQuery string) string {
	pairs := strings.Split(rawQuery, "&")
	changed := false
	for i, pair := range pairs {
		rawKey, _, hasValue := strings.Cut(pair, "=")
		if !hasValue {
			continue
		}
		key := rawKey
		if unescaped, err := url.QueryUnescape(rawKey); err == nil {
			key = unescaped
		}
		if isSensitiveQueryKey(key) {
			pairs[i] = rawKey + "=" + queryRedactedPlaceholder
			changed = true
		}
	}
	if !changed {
		return rawQuery
	}
	return strings.Join(pairs, "&")
}

// isSensitiveQueryKey reports whether the (already unescaped) query key
// contains a sensitive fragment as a case-insensitive substring (13-obs
// §2.5: token/key/secret parameters).
func isSensitiveQueryKey(key string) bool {
	lower := strings.ToLower(key)
	return slices.ContainsFunc(sensitiveQueryKeyFragments, func(frag string) bool {
		return strings.Contains(lower, frag)
	})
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
