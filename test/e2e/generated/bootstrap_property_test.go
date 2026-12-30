package generated_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_GeneratedPatchedSelfSync(t *testing.T) {
	harness.RunSeeds(t, 4, func(t *testing.T, seed uint64) {
		t.Helper()
		checkPatchedSelfSync(t, seed, nil)
	})
}

func FuzzPatchedSelfSync(f *testing.F) {
	for seed := uint64(1860); seed <= 1863; seed++ {
		f.Add(seed, []byte(nil))
	}
	f.Fuzz(checkPatchedSelfSync)
}

func checkPatchedSelfSync(t *testing.T, seed uint64, payload []byte) {
	t.Helper()
	harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GeneratePatchedSelfSync(payload))
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_CheckoutSource(t *testing.T) {
	harness.RunAcquisitions(t, fluxgen.CheckoutLayouts, fluxgen.GenerateCheckoutSource)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_InstallerChain(t *testing.T) {
	harness.RunRepositories(t, fluxgen.InstallerIgnorePolicies, fluxgen.GenerateInstallerChain)
}

func FuzzInstallerChain(f *testing.F) {
	f.Add(uint64(5709845886452217219))
	f.Fuzz(func(t *testing.T, seed uint64) {
		harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateInstallerChain)
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_SyncProjection(t *testing.T) {
	harness.RunRepositories(t, fluxgen.SyncProjectionLayouts, fluxgen.GenerateSyncProjection(false))
	if seed, pinned := harness.ReplayFixtureSeed(t); pinned && fluxgen.NamedSync(seed) {
		t.Run("custom", func(t *testing.T) {
			harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateSyncProjection(true))
		})
	}
}

func FuzzSyncProjection(f *testing.F) {
	f.Add(uint64(13), true)
	f.Add(uint64(14), true)
	f.Add(uint64(15), true)
	f.Fuzz(func(t *testing.T, seed uint64, custom bool) {
		harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateSyncProjection(custom))
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_SourceBindings(t *testing.T) {
	harness.RunRepositories(t, 5, fluxgen.GenerateSourceBindings)
}
