package substitution_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_ReadinessParity(t *testing.T) {
	open := harness.Prepare(t, "readiness-parity")
	for _, name := range []string{
		"helmrelease-rename-substitute-inline",
		"helmrelease-rename-substitute-replacement",
		"helmrelease-rename-substitute-from",
		"helmrelease-rename-patched-configmap",
		"helmrelease-rename-expression",
	} {
		t.Run(name, func(t *testing.T) {
			open(t, name).Check(t)
		})
	}
}
