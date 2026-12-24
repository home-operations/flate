package cli

import (
	"testing"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

// The baseline must retain its original checkout location to resolve the granted sibling.
//
//nolint:paralleltest // runCLI replaces process-wide logging.
func TestRun_ReferenceRootsGitBaseline(t *testing.T) {
	fixture := testfixture.Materialize(t, "reference-roots-git-baseline", "annotation-edit")
	for _, step := range fixture.Plan.Steps {
		t.Run(step.ID, func(t *testing.T) {
			inv := step.Invoke
			args := make([]string, len(inv.Argv))
			for i, arg := range inv.Argv {
				args[i] = fixture.Resolve(t, arg, "")
			}
			got := runCLI(t, args...)
			assert.Equal(t, got.code, *inv.Expect.Code)
			assert.Diff(t, got.stdout, fixture.Read(t, inv.Expect.Stdout, ""))
			assert.Diff(t, got.stderr, fixture.Read(t, inv.Expect.Stderr, ""))
		})
	}
}
