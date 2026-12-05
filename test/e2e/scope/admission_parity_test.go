package scope_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_AdmissionParity(t *testing.T) {
	const scenario = "admission-parity"
	testScopeCases(t, scenario, []string{
		"entry-generated-input",
		"emitted-ordering-target",
		"ordering-outside-path",
	})
	t.Run("unchanged-entry", func(t *testing.T) {
		for _, result := range harness.Open(t, scenario, "unchanged-entry").RunWithWork(t) {
			if result.Step != "diff" {
				continue
			}
			work := result.ReconcileWork(t)
			for i := range work {
				row := &work[i]
				if row.Phase == "admission" || row.Counts.Attempts == 0 {
					continue
				}
				switch row.Owner {
				case "Kustomization.kustomize.toolkit.fluxcd.io/flux-system/unrelated-healthy",
					"Kustomization.kustomize.toolkit.fluxcd.io/flux-system/unrelated-failing":
					t.Errorf("side %d: %s made %d %s attempts",
						row.Tree.Side, row.Owner, row.Counts.Attempts, row.Phase)
				}
			}
		}
	})
}
