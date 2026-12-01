package scope_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_LiteralEntry(t *testing.T) {
	fixture := harness.Open(t, "entry-root", "literal-app")
	fixture.Check(t)
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_SelfRefPatchedDuplicate(t *testing.T) {
	testScopeCases(t, "self-ref-patched-duplicate", []string{"patched", "control"})
}
