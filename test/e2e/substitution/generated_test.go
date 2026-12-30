// Package substitution tests data reading, substitution and inherited patches.
package substitution_test

import (
	"strconv"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_SubstitutionCycle(t *testing.T) {
	harness.RunRepositories(t, fluxgen.SubstitutionCycles, fluxgen.GenerateSubstitutionCycle)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ReaderCache(t *testing.T) {
	harness.RunRepositories(t, fluxgen.ReaderCacheLayouts, fluxgen.GenerateSubstitutionCache)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ProducerRead(t *testing.T) {
	if _, replay := harness.ReplayFixtureSeed(t); !replay {
		cutoff := harness.GeneratedCutoff(t)
		for _, seed := range []uint64{9484374602628742096, 9484374602628742099} {
			t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
				harness.CheckRepository(t, seed, cutoff, fluxgen.GenerateProducer)
			})
		}
	}
	harness.RunRepositories(t, fluxgen.ProducerLayouts, fluxgen.GenerateProducer)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_SubstitutedMembers(t *testing.T) {
	harness.RunRepositories(t, fluxgen.SubstitutedSelections, fluxgen.GenerateSubstitutedSelection)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ComponentProducer(t *testing.T) {
	harness.RunRepositories(t, fluxgen.ComponentReads, fluxgen.GenerateSecretComponent(false))
	if seed, pinned := harness.ReplayFixtureSeed(t); pinned {
		t.Run("stable-reader", func(t *testing.T) {
			harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateSecretComponent(true))
		})
	}
}

func FuzzComponentProducer(f *testing.F) {
	f.Add(uint64(9), false)
	f.Add(uint64(9), true)
	f.Add(uint64(10), true)
	f.Fuzz(func(t *testing.T, seed uint64, stableReader bool) {
		harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateSecretComponent(stableReader))
	})
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_VariableReads(t *testing.T) {
	harness.RunRepositories(t, fluxgen.VariableInputs, fluxgen.GenerateVariableReads)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_DependencyInputs(t *testing.T) {
	harness.RunAcquisitions(t, fluxgen.DependencyInputLayouts, fluxgen.GenerateDependencyInputs)
}

//nolint:paralleltest // The CLI changes process-wide state.
func TestE2E_DataPublication(t *testing.T) {
	harness.RunRepositories(t, fluxgen.PublishedData, fluxgen.GeneratePublishedData)
}
