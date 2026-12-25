package generated_test

import (
	"strconv"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_GeneratedArtifactValues(t *testing.T) {
	cutoff := harness.GeneratedCutoff(t)
	seed := harness.FreshFixtureSeed(t)
	index := 0
	for mode := fluxgen.Committed; mode <= fluxgen.Dirty; mode++ {
		for _, split := range []bool{false, true} {
			for _, rootEntry := range []bool{false, true} {
				choice := fluxgen.ArtifactValuesChoice{Mode: mode, Split: split, RootEntry: rootEntry}
				//nolint:thelper // runGeneratedCase passes the callback to t.Run.
				runGeneratedCase(t, cutoff, strconv.Itoa(index), func(t *testing.T) {
					spec := fluxgen.ArtifactValuesConstrained(seed, choice)
					harness.CheckGenerated(t, &spec, cutoff)
				})
				index++
			}
		}
	}
}
