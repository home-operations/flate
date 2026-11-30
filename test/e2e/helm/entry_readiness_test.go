package helm_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_EntryApplicationRendered(t *testing.T) {
	open := harness.Prepare(t, "entry-applicator")
	for _, name := range []string{
		"entry-application-rendered-fluxinstance",
		"entry-application-rendered-kustomization",
	} {
		t.Run(name, func(t *testing.T) {
			open(t, name).Check(t)
		})
	}
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_ReadinessParity(t *testing.T) {
	open := harness.Prepare(t, "readiness-parity")
	for _, name := range []string{
		"helmrelease-rename",
		"helmrelease-rename-replacement",
	} {
		t.Run(name, func(t *testing.T) {
			open(t, name).Check(t)
		})
	}
}
