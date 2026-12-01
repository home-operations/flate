package e2e_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // The CLI fixture changes process-wide state.
func TestE2E_DefaultDiffEntry(t *testing.T) {
	fixture := harness.Open(t, "default-diff-entry", "dirty-head")
	fixture.Check(t)
}
