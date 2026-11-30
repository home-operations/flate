package scope_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // The CLI harness changes process-global state.
func TestE2E_DiffEnvGeneratorChain(t *testing.T) {
	open := harness.Prepare(t, "diff-env-generator-chain")
	for _, direction := range []string{"forward", "reverse"} {
		t.Run(direction, func(t *testing.T) {
			open(t, direction).Check(t)
		})
	}
}
