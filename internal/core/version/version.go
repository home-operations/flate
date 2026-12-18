// Package version lives in core so cmd/flate can set what the engine reads.
package version

//nolint:gochecknoglobals // cmd/flate records the resolved build version once at startup.
var userAgent = "flate/dev"

// Set MUST run before any command starts: reads are unsynchronized.
func Set(v string) {
	userAgent = "flate/" + v
}

// UserAgent stays flate/dev for SDK embedders, which never run cmd/flate.
func UserAgent() string {
	return userAgent
}
