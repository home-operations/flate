package output_test

import (
	"strconv"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_GeneratedCLI(t *testing.T) {
	harness.RunRepositories(t, fluxgen.CLILayouts, fluxgen.GenerateCLI)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_GeneratedCLIFilters(t *testing.T) {
	cutoff := harness.GeneratedCutoff(t)
	// The named YAML builds cover each filter input and precedence branch with exact output.
	for _, seed := range [...]uint64{
		112, 329, 369, 404, 584, 689, 818, 850, 2612, 3105, 4449, 7580, 9156, 21052, 25841, 29347, 510373,
	} {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateCLIFilter)
		})
	}
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_CLIBindings(t *testing.T) {
	harness.RunRepositories(t, fluxgen.BindingLayouts, fluxgen.GenerateCLIBindings)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_OutputFormats(t *testing.T) {
	harness.RunRepositories(t, fluxgen.PresentationLayouts, fluxgen.GeneratePresentation)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_DependencyReport(t *testing.T) {
	harness.RunRepositories(t, fluxgen.DependencyReportLayouts, fluxgen.GenerateDependencyReport)
}

func FuzzCLIProperties(f *testing.F) {
	const families, history = 14, 3
	for operation := range uint8(families) {
		f.Add(uint64(0), operation)
	}
	for cleanup := range fluxgen.ApplicationCleanups {
		f.Add(uint64(fluxgen.RootApplication), history+families*cleanup)
	}
	f.Fuzz(func(t *testing.T, seed uint64, operation uint8) {
		cutoff := harness.ExplorationCutoff(t)
		switch operation % families {
		case 0:
			harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateCLI)
		case 1:
			harness.CheckRepository(
				t,
				seed,
				cutoff,
				fluxgen.GenerateSelection(operation/families%2 == 1 && fluxgen.SelectionVariant(seed) != ""),
			)
		case 2:
			harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateKustomizeInputs)
		case history:
			cleanup := fluxgen.ApplicationCleanup(operation / families % fluxgen.ApplicationCleanups)
			harness.CheckAcquisition(t, seed, cutoff, cleanup.GenerateHistorySelection)
		case 4:
			harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateArtifactProvider)
		case 5:
			harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateSubstitution)
		case 6:
			harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateInputScope)
		case 7:
			harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateLocalChart)
		case 8:
			harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateReleaseIdentity)
		case 9:
			harness.CheckAcquisition(t, seed, cutoff, fluxgen.GenerateEntryPackages)
		case 10:
			harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateCLIBindings)
		case 11:
			harness.CheckRepository(t, seed, cutoff, fluxgen.GeneratePresentation)
		case 12:
			harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateDependencyReport)
		case 13:
			harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateInputCoverage)
		}
	})
}
