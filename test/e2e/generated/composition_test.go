package generated_test

import (
	"strconv"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ComposedRepositories(t *testing.T) {
	// Each producer and comparison route gets a replayable example.
	for _, seed := range fluxgen.CompositionSeeds() {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			checkComposedRepository(t, seed, false, fluxgen.InspectComposition)
		})
	}
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_SelfManagedEntry(t *testing.T) {
	seed := harness.FreshFixtureSeed(t)
	t.Run("sibling", func(t *testing.T) {
		harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateSelfManagedEntry(false))
	})
	if _, pinned := harness.ReplayFixtureSeed(t); pinned {
		t.Run("overlap", func(t *testing.T) {
			harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateSelfManagedEntry(true))
		})
	}
}

func FuzzSelfManagedEntry(f *testing.F) {
	f.Add(uint64(10), false)
	f.Add(uint64(10), true)
	f.Fuzz(func(t *testing.T, seed uint64, overlap bool) {
		harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateSelfManagedEntry(overlap))
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_FreshRepository(t *testing.T) {
	seed := harness.FreshFixtureSeed(t)
	t.Run("declared", func(t *testing.T) {
		checkComposedRepository(t, seed, true, fluxgen.InspectComposition)
	})
	t.Run("inferred", func(t *testing.T) {
		checkComposedRepository(t, seed, false, fluxgen.InspectComposition)
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ComposedChanges(t *testing.T) {
	seed := harness.FreshFixtureSeed(t)
	t.Run("value", func(t *testing.T) {
		checkComposedRepository(t, seed, true, fluxgen.CompareValue)
	})
	if _, pinned := harness.ReplayFixtureSeed(t); pinned {
		t.Run("checkout", func(t *testing.T) {
			checkComposedRepository(t, seed, true, fluxgen.CompareCheckout)
		})
		t.Run("declared", func(t *testing.T) {
			checkComposedRepository(t, seed, true, fluxgen.CompareWorkloads)
		})
		t.Run("inferred", func(t *testing.T) {
			checkComposedRepository(t, seed, false, fluxgen.CompareWorkloads)
		})
	}
}

func FuzzComposedRepositories(f *testing.F) {
	for _, seed := range []uint64{0, 1, 2, 59, 38, 6018027440687170962} {
		f.Add(seed, false)
	}
	// Keep direct and artifact readers, all data edges and baselines, and each workload edit.
	for _, seed := range []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8, 14, 16, 21, 28, 29, 35, 58, 92} {
		f.Add(seed, true)
	}
	f.Fuzz(func(t *testing.T, seed uint64, compare bool) {
		check := fluxgen.InspectComposition
		if compare {
			check = fluxgen.CompareWorkloads
		}
		checkComposedRepository(t, seed, false, check)
	})
}

func checkComposedRepository(t *testing.T, seed uint64, declareProvider bool, check fluxgen.CompositionCheck) {
	t.Helper()
	cutoff := harness.ExplorationCutoff(t)
	plan, model := fluxgen.Compose(t, seed, declareProvider, check)

	fixture := harness.OpenGenerated(t, plan, cutoff)
	if model.GitURL == "" {
		fixture.ForbidGit(t)
	} else {
		fixture.UseSparseGit(t, model.GitURL, model.Witnesses)
	}
	harness.CheckModelDocuments(t, fixture.Check(t), model.Documents)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ReleaseScope(t *testing.T) {
	for _, seed := range []uint64{0, 1, 2, 3, harness.FreshFixtureSeed(t)} {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			harness.CheckRepository(t, seed, harness.GeneratedCutoff(t), fluxgen.GenerateReleaseScope)
		})
	}
}
