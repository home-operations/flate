package e2e_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // The CLI fixture changes process-wide state.
func TestE2E_DiffRemovedKustomization(t *testing.T) {
	for _, direction := range []string{"remove", "restore"} {
		t.Run(direction, func(t *testing.T) {
			fixture := harness.Open(t, "diff-removed-kustomization", direction)
			fixture.Check(t)
		})
	}
}
