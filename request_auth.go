package resty

import "encoding/base64"

// SetBasicAuth sets HTTP Basic authentication by writing the
// "Authorization: Basic base64(username:password)" header (11-api §3.3). It is
// implemented purely via SetHeader; Request carries no dedicated auth field.
// No validation is performed on the credentials (guardrail G-09), and the
// cold-path construction avoids fmt (guardrail G-08).
func (r *Request) SetBasicAuth(username, password string) *Request {
	cred := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
	return r.SetHeader("Authorization", "Basic "+cred)
}

// SetBearerAuthToken sets Bearer token authentication by writing the
// "Authorization: Bearer <token>" header (11-api §3.3). It is implemented
// purely via SetHeader; Request carries no dedicated auth field.
func (r *Request) SetBearerAuthToken(token string) *Request {
	return r.SetHeader("Authorization", "Bearer "+token)
}
