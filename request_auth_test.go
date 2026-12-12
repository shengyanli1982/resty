package resty

// Authentication tests for Request.
//
// SSOT: docs/design/14-testing-strategy.md §3.2 (T-108/T-109) and
// docs/design/11-api-design.md §3.3: auth is expressed purely through the
// Authorization header. The expected value below is the literal pinned by the
// T-108 table row ("Basic dTpw" = base64("u:p")); no assertion is derived
// from the implementation.

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestRequest_SetBasicAuth is T-108: SetBasicAuth("u","p") MUST produce the
// header "Authorization: Basic dTpw" (14-testing §3.2 T-108, 11-api §3.3).
func TestRequest_SetBasicAuth(t *testing.T) {
	r := New().R()

	ret := r.SetBasicAuth("u", "p")
	require.Same(t, r, ret)
	require.Equal(t, "Basic dTpw", r.header.Get("Authorization"),
		"base64(\"u:p\") MUST be dTpw (14-testing T-108)")
}

// TestRequest_SetBearerAuthToken is T-109: SetBearerAuthToken("tok") MUST
// produce the header "Authorization: Bearer tok" (14-testing §3.2 T-109,
// 11-api §3.3).
func TestRequest_SetBearerAuthToken(t *testing.T) {
	r := New().R()

	ret := r.SetBearerAuthToken("tok")
	require.Same(t, r, ret)
	require.Equal(t, "Bearer tok", r.header.Get("Authorization"))
}
