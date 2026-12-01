package e2e_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_RootlessAggregate(t *testing.T) {
	for _, name := range []string{"plain-files", "compatible-packages-and-plain-files", "authored-builder-authority", "incompatible-packages", "generator-only-package", "generator-only-package-diff", "namespace-dependencies", "ancestor-bootstrap", "ancestor-bootstrap-indexed-producer"} {
		t.Run(name, func(t *testing.T) {
			fixture := harness.Open(t, "rootless-aggregate", name)
			fixture.Check(t)
		})
	}
}
