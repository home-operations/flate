package helm_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // The CLI harness changes process-global logging and environment.
func TestE2E_DiffSupplySOPSConverges(t *testing.T) {
	for _, name := range []string{"reported", "no-supply", "unchanged", "no-parent", "build", "reversed"} {
		t.Run(name, func(t *testing.T) {
			fixture := harness.Open(t, "diff-supply-sops-hang", name)
			fixture.Check(t)
		})
	}
}
