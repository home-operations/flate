// Package version lives in core so cmd/flate can set what the engine reads.
package version

import "net/http"

//nolint:gochecknoglobals // cmd/flate records the resolved build version once at startup.
var userAgent = http.Header{"User-Agent": {"flate/dev"}}

// Set MUST run before any command starts: reads are unsynchronized.
func Set(v string) {
	userAgent = http.Header{"User-Agent": {"flate/" + v}}
}

// UserAgentHeader is shared across clients and MUST be treated as read-only.
func UserAgentHeader() http.Header {
	return userAgent
}
