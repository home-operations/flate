package output_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_Diff_ProducerMoves(t *testing.T) {
	open := harness.Prepare(t, "producer-moves")
	for _, name := range []string{"resourceset", "kustomizations", "content-edits", "clusters", "partial"} {
		t.Run(name, func(t *testing.T) {
			open(t, name).Check(t)
		})
	}
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_NamespaceDiff(t *testing.T) {
	open := harness.Prepare(t, "namespace-scope")
	for _, name := range []string{"changed", "added", "removed", "renamed", "deployment", "custom-resource"} {
		t.Run(name, func(t *testing.T) {
			open(t, "namespace-diff-"+name).Check(t)
		})
	}
}
