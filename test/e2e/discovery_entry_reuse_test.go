package e2e_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-global logging and environment.
func TestE2E_DiscoveryEntryReuseNilSource(t *testing.T) {
	for _, name := range []string{"reported", "no-patches", "no-root-declarations", "missing-tag"} {
		t.Run(name, func(t *testing.T) {
			fixture := harness.Open(t, "discovery-entry-reuse-nil-source", name)
			fixture.Check(t)
		})
	}
}
