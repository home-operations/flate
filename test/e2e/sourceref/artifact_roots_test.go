package sourceref_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_ArtifactGenerator(t *testing.T) {
	open := harness.Prepare(t, "artifact-reach")
	for _, name := range []string{
		"artifact-generator--bootstrap-input",
		"artifact-generator--emitted-changed-only-diff",
		"artifact-generator--input-source-changed-only",
		"artifact-generator--input-source-changed-only-reverse-committed",
		"artifact-generator--copied-input",
		"artifact-generator--copied-whole-source",
		"artifact-generator--copied-whole-source-reverse-committed",
		"artifact-generator--copied-renamed-destination",
		"artifact-generator--copied-unrelated-path",
		"artifact-generator--copied-consumer-edit",
		"artifact-generator--copied-reverse-committed",
	} {
		t.Run(name, func(t *testing.T) {
			open(t, name).Check(t)
		})
	}
}

//nolint:paralleltest // The CLI harness changes process-global state.
func TestE2E_DiscoveryRemoteSourceWalk(t *testing.T) {
	open := harness.Prepare(t, "discovery-remote-source-walk")
	for _, name := range []string{"fetched", "fetched-root", "both-changed", "reference-added", "reference-removed"} {
		t.Run(name, func(t *testing.T) {
			open(t, name).Check(t)
		})
	}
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
