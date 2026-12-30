package scope_test

import (
	"strconv"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_HistorySelection(t *testing.T) {
	harness.RunAcquisitions(t, fluxgen.HistoryLayouts, fluxgen.DeleteApplication.GenerateHistorySelection)
	seed, pinned := harness.ReplayFixtureSeed(t)
	if pinned && seed%fluxgen.HistoryLayouts == fluxgen.RootApplication {
		for _, edit := range []struct {
			name    string
			cleanup fluxgen.ApplicationCleanup
		}{
			{"delete-payload", fluxgen.DeletePayload},
			{"recipe-only", fluxgen.EditRecipeOnly},
			{"delete-declaration", fluxgen.DeleteDeclaration},
		} {
			t.Run(edit.name, func(t *testing.T) {
				harness.CheckAcquisition(t, seed, harness.ExplorationCutoff(t), edit.cleanup.GenerateHistorySelection)
			})
		}
	}
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_Selection(t *testing.T) {
	harness.RunRepositories(t, fluxgen.SelectionLayouts, fluxgen.GenerateSelection(false))
	seeds := []uint64{15, 21}
	if seed, pinned := harness.ReplayFixtureSeed(t); pinned {
		seeds = []uint64{seed}
	}
	for _, seed := range seeds {
		variant := fluxgen.SelectionVariant(seed)
		if variant == "" {
			continue
		}
		t.Run(variant, func(t *testing.T) {
			harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateSelection(true))
		})
	}
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_KustomizeInputs(t *testing.T) {
	cutoff := harness.GeneratedCutoff(t)
	for _, seed := range [...]uint64{0, 1, 2, 3, 4, 5, 8, 13, 15, 27, 30} {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateKustomizeInputs)
		})
	}
	t.Run("fresh", func(t *testing.T) {
		harness.CheckRepository(t, harness.FreshFixtureSeed(t), cutoff, fluxgen.GenerateKustomizeInputs)
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ClusterOrdering(t *testing.T) {
	seed := harness.FreshFixtureSeed(t)
	for _, tc := range []struct {
		name   string
		layout fluxgen.ClusterOrdering
	}{
		{"isolated", fluxgen.IsolatedClusters},
		{"unfiltered", fluxgen.UnfilteredClusters},
		{"single", fluxgen.SingleCluster},
		{"instance-ordering", fluxgen.InstanceOrdering},
	} {
		t.Run(tc.name, func(t *testing.T) {
			harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), tc.layout.Generate)
		})
	}
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_InputScope(t *testing.T) {
	harness.RunRepositories(t, 10, fluxgen.GenerateInputScope)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ReleaseIdentity(t *testing.T) {
	harness.RunRepositories(t, fluxgen.ReleaseIdentityLayouts, fluxgen.GenerateReleaseIdentity)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_EntryPackages(t *testing.T) {
	harness.RunAcquisitions(t, fluxgen.EntryPackageLayouts, fluxgen.GenerateEntryPackages)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_DeclarationFrontier(t *testing.T) {
	harness.RunRepositories(t, fluxgen.DeclarationLayouts, fluxgen.GenerateDeclarationFrontier)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_InputCoverage(t *testing.T) {
	harness.RunRepositories(t, fluxgen.InputCoverageLayouts, fluxgen.GenerateInputCoverage)
}
