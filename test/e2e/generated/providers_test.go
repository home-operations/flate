package generated_test

import (
	"strconv"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ResourceSetProviderReach(t *testing.T) {
	cutoff := harness.GeneratedCutoff(t)
	// Keep selector joins and departures, sibling inputs, named and scoped reads, and a Cartesian product in the default run.
	seeds := []uint64{0, 4, 8, 11, 17, 492, 1316, 28}
	if seed, pinned := harness.ReplayFixtureSeed(t); pinned {
		seeds = []uint64{seed}
	}
	for _, seed := range seeds {
		//nolint:thelper // runGeneratedCase passes the callback to t.Run.
		runGeneratedCase(t, cutoff, strconv.FormatUint(seed, 10), func(t *testing.T) {
			spec := fluxgen.ResourceSetProviders(seed)
			harness.CheckGenerated(t, &spec, cutoff)
		})
	}
}
