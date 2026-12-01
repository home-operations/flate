package e2e_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_EntryUnknownProjection(t *testing.T) {
	for _, name := range []string{"rootless", "real-parent"} {
		t.Run(name, func(t *testing.T) {
			fixture := harness.Open(t, "entry-unknown-projection", name)
			fixture.Check(t)
		})
	}
}
