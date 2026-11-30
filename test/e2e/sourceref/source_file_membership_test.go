package sourceref_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-global logging and environment.
func TestE2E_SourceFileMembership(t *testing.T) {
	for _, name := range []string{"specignore", "f7-include-ignored", "mini1", "templates", "sourceignore"} {
		t.Run(name, func(t *testing.T) {
			fixture := harness.Open(t, "flux-source-membership", name)
			fixture.Check(t)
		})
	}
}
