package scope_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_UnclaimedPathWithoutHistory(t *testing.T) {
	fixture := harness.Open(t, "unclaimed-change", "unclaimed-path-without-history")
	fixture.Check(t)
}
