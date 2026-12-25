package generated_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_ResourceSetPublication(t *testing.T) {
	harness.RunSeeds(t, 4, func(t *testing.T, seed uint64) {
		t.Helper()
		checkResourceSetPublication(t, seed, nil)
	})
}

func FuzzResourceSetPublication(f *testing.F) {
	for _, seed := range []uint64{0, 1, 2, 3, 4, 5, 7, 9, 11, 13, 15, 16, 17, 24, 28, 32, 33, 36, 37, 40, 44, 64, 65, 68, 69, 72, 76, 77, 80, 84, 88} {
		f.Add(seed, []byte(nil))
	}
	f.Fuzz(checkResourceSetPublication)
}

func checkResourceSetPublication(t *testing.T, seed uint64, payload []byte) {
	t.Helper()
	harness.CheckRepository(t, seed, harness.ExplorationCutoff(t), fluxgen.GenerateResourceSets(payload))
}
