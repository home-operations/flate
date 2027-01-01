package e2e_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_EntryAssembly(t *testing.T) {
	harness.RunRepositories(t, fluxgen.EntryAssemblyLayouts, fluxgen.GenerateEntryAssembly(false))
	if seed, pinned := harness.ReplayFixtureSeed(t); pinned && fluxgen.EntryAlias(seed) {
		t.Run("alias", func(t *testing.T) {
			harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateEntryAssembly(true))
		})
	}
}

func FuzzEntryAssembly(f *testing.F) {
	f.Add(uint64(10), false)
	f.Add(uint64(10), true)
	f.Add(uint64(12), true)
	f.Fuzz(func(t *testing.T, seed uint64, alias bool) {
		harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateEntryAssembly(alias))
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_EntryPackages(t *testing.T) {
	harness.RunAcquisitions(t, fluxgen.EntryPackageLayouts, fluxgen.GenerateEntryPackages)
}
