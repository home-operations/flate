package scope_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // The CLI harness changes process-global state.
func TestE2E_Diff_GeneratorPairing(t *testing.T) {
	for _, name := range []string{"bare-configmap", "bare-secret", "flux"} {
		t.Run(name, func(t *testing.T) {
			testScopeCase(t, "diff-generator-pairing", name)
		})
	}
}

//nolint:paralleltest // The CLI harness changes process-global state.
func TestE2E_Diff_SubstitutedGenerator(t *testing.T) {
	fixture := harness.Open(t, "diff-substituted-generator", "renames")
	const owner = "Kustomization.kustomize.toolkit.fluxcd.io/flux-system/apps"
	for _, result := range fixture.RunWithWork(t) {
		if result.RenderPersistenceDisabled() {
			continue
		}
		work := result.ReconcileWork(t).ByOwner()
		for _, side := range []string{"0", "1"} {
			render, lookup := work[[3]string{side, owner, "kustomize"}], work[[3]string{side, owner, "cache"}]
			t.Logf("%s side %s: engine calls %d, cache services %d", result.Step, side, render[0], lookup[1])
			if render[0] != 0 || lookup[1] == 0 {
				t.Errorf("%s side %s: render work %v, cache work %v", result.Step, side, render, lookup)
			}
		}
	}
}
