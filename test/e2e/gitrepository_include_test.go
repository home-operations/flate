package e2e_test

import (
	"slices"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-global logging and environment.
func TestE2E_GitRepositoryIncludeSOPSUnreadable(t *testing.T) {
	open := harness.Prepare(t, "artifact-composition")
	for _, name := range []string{"sops", "sops-required-secret"} {
		t.Run(name, func(t *testing.T) {
			testIncludeCase(t, name, open(t, name))
		})
	}
}

//nolint:paralleltest // cli.Run changes process-global logging and environment.
func TestE2E_GitRepositoryIncludeDiff(t *testing.T) {
	open := harness.Prepare(t, "artifact-composition")
	for _, name := range []string{"independent-diff", "outside-copied-path", "include-added", "include-removed", "include-destination", "include-reordered", "shallow-authored-pin", "nested-includes", "filtered-input-change", "remote-branch-history", "missing-historical-input"} {
		t.Run(name, func(t *testing.T) {
			testIncludeCase(t, name, open(t, name))
		})
	}
}

//nolint:paralleltest // cli.Run changes process-global logging and environment.
func TestE2E_GitRepositoryIncludeEntry(t *testing.T) {
	open := harness.Prepare(t, "artifact-composition")
	for _, name := range []string{"composed-entry", "directory-conflict"} {
		t.Run(name, func(t *testing.T) {
			testIncludeCase(t, name, open(t, name))
		})
	}
}

func testIncludeCase(t *testing.T, name string, fixture *harness.Case) {
	t.Helper()
	want := fixture.Want(t)
	if name == "independent-diff" {
		if ordinary := fixture.Run(t); !slices.Equal(ordinary, want) {
			t.Fatalf("ordinary fetch:\nwant %#v\ngot %#v", want, ordinary)
		}
		const witness = "kubernetes/components/cnpg-common/backup-values.yaml"
		fixture.UseSparseGit(t, "git://input.fixture.invalid/repo", map[string]string{
			"remote-before": witness,
			"remote-after":  witness,
		})
	}
	first, second := fixture.Run(t), fixture.Run(t)
	if !slices.Equal(first, want) {
		t.Fatalf("first sequence:\nwant %#v\ngot %#v", want, first)
	}
	if !slices.Equal(second, want) {
		t.Fatalf("second sequence:\nwant %#v\ngot %#v", want, second)
	}
	if !slices.Equal(first, second) {
		t.Fatalf("sequences differ:\nfirst %#v\nsecond %#v", first, second)
	}
}
