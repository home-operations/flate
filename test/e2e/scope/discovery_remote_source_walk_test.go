package scope_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // The CLI harness changes process-global state.
func TestE2E_DiscoveryRemoteSourceWalk(t *testing.T) {
	testScopeCases(t, "discovery-remote-source-walk", []string{
		"local-control", "root", "subpath", "neighbor", "shared", "fetched", "fetched-root",
		"both-changed", "reference-added", "reference-removed",
	})
	t.Run("sparse-fetched", func(t *testing.T) {
		open := harness.Prepare(t, "discovery-sparse-git")
		for _, name := range []string{"added", "removed"} {
			t.Run(name, func(t *testing.T) {
				fixture := open(t, name)
				want := fixture.Want(t)
				harness.CheckResults(t, want, fixture.Run(t))
				fixture.UseSparseGit(t, "git://sparse.fixture.invalid/remote", nil)
				harness.CheckResults(t, want, fixture.Run(t))
			})
		}
	})
}
