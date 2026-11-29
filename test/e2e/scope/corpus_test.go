package scope_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

func testScopeCase(t *testing.T, scenario, name string) {
	t.Helper()
	harness.Open(t, scenario, name).Check(t)
}

func testScopeCases(t *testing.T, scenario string, names []string) {
	t.Helper()
	open := harness.Prepare(t, scenario)
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			open(t, name).Check(t)
		})
	}
}
