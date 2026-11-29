// Package resty provides a minimal, resource-safe HTTP client for Go.
//
// resty is the unified HTTP layer for the shengyanli1982 ecosystem. Resource
// safety is its first design goal: callers never leak response bodies or
// connections, even on error paths.
//
// The API is under active development and not functional yet. Planned minimal
// usage (sketch only):
//
//	resp, err := resty.Get("https://api.example.com/users")
//	if err != nil {
//		return err
//	}
//	defer resp.Close()
package resty
