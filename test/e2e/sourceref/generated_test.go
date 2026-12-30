package sourceref_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_SourceFilter(t *testing.T) {
	harness.RunSeeds(t, 4, func(t *testing.T, seed uint64) {
		t.Helper()
		plan, model := fluxgen.GenerateSourceFilter(t, seed)

		fixture := harness.OpenGenerated(t, plan, harness.GeneratedCutoff(t))
		harness.CheckModelDocuments(t, fixture.Check(t), model)
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_SourceAuthority(t *testing.T) {
	harness.RunRepositories(t, 4, fluxgen.GenerateSourceAuthority)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_SourceEntry(t *testing.T) {
	harness.RunRepositories(t, 5, fluxgen.GenerateSourceEntry)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ArtifactCopies(t *testing.T) {
	harness.RunRepositories(t, 5, fluxgen.GenerateArtifactCopies)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ArtifactNamespace(t *testing.T) {
	harness.RunRepositories(t, 8, fluxgen.GenerateArtifactNamespace)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ArtifactPaths(t *testing.T) {
	harness.RunRepositories(t, 4, fluxgen.GenerateArtifactPaths)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_SparseEntry(t *testing.T) {
	harness.RunSeeds(t, 2, func(t *testing.T, seed uint64) {
		t.Helper()
		plan, want, endpoint := fluxgen.GenerateSparseEntry(t, seed)

		fixture := harness.OpenGenerated(t, plan, harness.GeneratedCutoff(t))
		harness.CheckModelDocuments(t, fixture.CheckWithSparseGit(t, endpoint, nil), want)
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_RemoteInputs(t *testing.T) {
	harness.RunSeeds(t, 9, func(t *testing.T, seed uint64) {
		t.Helper()
		plan, want := fluxgen.GenerateRemoteInputs(t, seed)

		fixture := harness.OpenGenerated(t, plan, harness.GeneratedCutoff(t))
		harness.CheckModelDocuments(t, fixture.Check(t), want)
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_RegistryEntry(t *testing.T) {
	harness.RunRepositories(t, 14, fluxgen.GenerateRegistryEntry)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_HeldSource(t *testing.T) {
	harness.RunRepositories(t, 8, fluxgen.GenerateHeldSource)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_HeldPair(t *testing.T) {
	harness.RunAcquisitions(t, 6, fluxgen.GenerateHeldPair)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_MachineSource(t *testing.T) {
	harness.RunRepositories(t, 7, fluxgen.GenerateMachineSource)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_SyncSkip(t *testing.T) {
	harness.RunRepositories(t, 1, fluxgen.GenerateSyncSkip)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_CheckoutPin(t *testing.T) {
	harness.RunAcquisitions(t, 8, fluxgen.GenerateCheckoutPin)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_DelayedPin(t *testing.T) {
	harness.RunAcquisitions(t, 6, fluxgen.GenerateDelayedPin)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_InheritedPin(t *testing.T) {
	harness.RunRepositories(t, 8, fluxgen.GenerateInheritedPin)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_PinnedChild(t *testing.T) {
	harness.RunRepositories(t, 7, fluxgen.GeneratePinnedChild)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_RootPin(t *testing.T) {
	harness.RunRepositories(t, 2, fluxgen.GenerateRootPin)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_PinInputs(t *testing.T) {
	harness.RunRepositories(t, fluxgen.PinInputLayouts, fluxgen.GeneratePinInputs)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_GitInclude(t *testing.T) {
	harness.RunSeeds(t, fluxgen.IncludeLayouts, func(t *testing.T, seed uint64) {
		t.Helper()
		plan, want, sparse := fluxgen.GenerateGitInclude(t, seed)

		fixture := harness.OpenGenerated(t, plan, harness.GeneratedCutoff(t))
		if sparse.Endpoint != "" {
			results := fixture.CheckWithSparseGit(t, sparse.Endpoint, sparse.Witnesses)
			harness.CheckModelDocuments(t, results, want)
			return
		}
		harness.CheckModelDocuments(t, fixture.Check(t), want)
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ArtifactHistory(t *testing.T) {
	harness.RunRepositories(t, fluxgen.CopyLayouts, fluxgen.GenerateArtifactHistory)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ArtifactReads(t *testing.T) {
	harness.RunRepositories(t, fluxgen.ReadLayouts, fluxgen.GenerateArtifactReads)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_EntryReads(t *testing.T) {
	harness.RunRepositories(t, fluxgen.EntryReadLayouts, fluxgen.GenerateEntryReads)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ArtifactProvider(t *testing.T) {
	harness.RunRepositories(t, 3, fluxgen.GenerateArtifactProvider)
}

//nolint:paralleltest // CLI invocations change process-global state.
func TestE2E_CheckoutMembership(t *testing.T) {
	harness.RunRepositories(t, fluxgen.CheckoutMemberships, fluxgen.GenerateCheckoutMembership)
}

//nolint:paralleltest // The CLI harness changes process-global state.
func TestE2E_SourceSupply(t *testing.T) {
	harness.RunAcquisitions(t, fluxgen.SourceSupplyLayouts, fluxgen.GenerateSourceSupply)
	t.Run("credential", func(t *testing.T) {
		harness.RunAcquisitions(t, 1, fluxgen.GenerateSourceCredential)
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_MissingChartInput(t *testing.T) {
	harness.RunRepositories(t, 1, fluxgen.GenerateMissingChartInput)
}
