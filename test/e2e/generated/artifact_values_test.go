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
	// Cover both entry shapes in each comparison mode.
	seeds := []uint64{0, 1, 2, 3, 5, 6, 12, 18, 50}
	if seed, pinned := harness.ReplayFixtureSeed(t); pinned {
		seeds = []uint64{seed}
	}
	for _, seed := range seeds {
		//nolint:thelper // runGeneratedCase passes the callback to t.Run.
		runGeneratedCase(t, cutoff, strconv.FormatUint(seed, 10), func(t *testing.T) {
			spec := fluxgen.ArtifactValues(seed)
			harness.CheckGenerated(t, &spec, cutoff)
		})
	}
}
