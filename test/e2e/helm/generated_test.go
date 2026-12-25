// Package helm tests Helm rendering, listing and diagnostics.
package helm_test

import (
	"strconv"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_HelmDocuments(t *testing.T) {
	harness.RunRepositories(t, 10, fluxgen.GenerateHelmDocuments)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_HelmValues(t *testing.T) {
	harness.RunRepositories(t, 6, fluxgen.GenerateHelmValues)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ChartInputs(t *testing.T) {
	harness.RunRepositories(t, 16, fluxgen.GenerateChartInputs)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ReleaseHistory(t *testing.T) {
	harness.RunSeeds(t, 4, func(t *testing.T, seed uint64) {
		t.Helper()
		plan, want := fluxgen.GenerateReleaseHistory(t, seed)

		fixture := harness.OpenGenerated(t, plan, harness.GeneratedCutoff(t))
		harness.CheckModelDocuments(t, fixture.Check(t), want)
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_RegistryRelease(t *testing.T) {
	harness.RunRepositories(t, fluxgen.RegistryLayouts, fluxgen.ReleaseInterval.GenerateRegistryRelease)
	if seed, pinned := harness.ReplayFixtureSeed(
		t,
	); pinned &&
		seed%fluxgen.RegistryLayouts == fluxgen.RegistryPatchedChain {
		t.Run("owner-interval", func(t *testing.T) {
			harness.CheckRepository(
				t,
				seed,
				harness.ExplorationCutoff(t),
				fluxgen.OwnerInterval.GenerateRegistryRelease,
			)
		})
	}
}

func FuzzRegistryRelease(f *testing.F) {
	f.Add(uint64(fluxgen.RegistryPatchedChain), false)
	f.Add(uint64(49), true)
	f.Add(uint64(82), true)
	f.Fuzz(func(t *testing.T, seed uint64, owner bool) {
		edit := fluxgen.ReleaseInterval
		if owner {
			edit = fluxgen.OwnerInterval
		}
		harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), edit.GenerateRegistryRelease)
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ChartReads(t *testing.T) {
	harness.RunRepositories(t, fluxgen.ChartReadLayouts, fluxgen.GenerateChartReads)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ChartDependencies(t *testing.T) {
	harness.RunRepositories(t, fluxgen.DependencyLayouts, fluxgen.GenerateDependencies)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_HelmChildren(t *testing.T) {
	harness.RunRepositories(t, fluxgen.EmissionLayouts, fluxgen.GenerateHelmChildren)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ChartArchive(t *testing.T) {
	harness.RunRepositories(t, 4, fluxgen.GenerateChartArchive)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_LocalChart(t *testing.T) {
	for _, seed := range []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 15, harness.FreshFixtureSeed(t)} {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			harness.CheckRepository(t, seed, harness.GeneratedCutoff(t), fluxgen.GenerateLocalChart)
		})
	}
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ValueInputs(t *testing.T) {
	harness.RunRepositories(t, fluxgen.ValueInputLayouts, fluxgen.GenerateValueInputs(false))
	if seed, pinned := harness.ReplayFixtureSeed(t); pinned {
		t.Run("overlap", func(t *testing.T) {
			harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateValueInputs(true))
		})
	}
}

func FuzzValueInputs(f *testing.F) {
	f.Add(uint64(9), false)
	f.Add(uint64(9), true)
	f.Fuzz(func(t *testing.T, seed uint64, overlap bool) {
		harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateValueInputs(overlap))
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_SuppliedChart(t *testing.T) {
	if _, replay := harness.ReplayFixtureSeed(t); !replay {
		cutoff := harness.GeneratedCutoff(t)
		for _, seed := range []uint64{6186813656763482284, 6186813656763482287} {
			t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
				harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateSuppliedChart)
			})
		}
	}
	harness.RunRepositories(t, fluxgen.SuppliedChartLayouts, fluxgen.GenerateSuppliedChart)
}
