package testutil

import (
	"regexp"
	"strings"
)

var testVerdictDuration = regexp.MustCompile(
	`^([[:space:]]*(✓|✗) [0-9]+ passed( · [0-9]+ (skipped|failed|blocked))*[[:space:]]+)([0-9]+h)?([0-9]+m)?[0-9]+(\.[0-9]+)?(ns|µs|us|ms|s|m|h)$`,
)

// NormalizeTestDuration uses the same verdict grammar as corpus-parity.sh.
func NormalizeTestDuration(stream string) string {
	lines := strings.Split(stream, "\n")
	for i, line := range lines {
		lines[i] = testVerdictDuration.ReplaceAllString(line, `${1}<DUR>`)
	}
	return strings.Join(lines, "\n")
}
