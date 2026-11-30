// Package substitution tests data reading, substitution and inherited patches.
package substitution_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

func runSubstitutionCases(t *testing.T, scenario string, names ...string) {
	t.Helper()
	open := harness.Prepare(t, scenario)
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			fixture := open(t, name)
			fixture.Check(t)
		})
	}
}
