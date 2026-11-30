package harness

import (
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

// RunWithWork compares the complete fixture results before reading a fresh debug replay.
func (c *Case) RunWithWork(t *testing.T) []Result {
	t.Helper()
	want := c.Want(t)
	for range 2 {
		assert.Diff(t, c.Run(t), want)
	}
	debug := c.Run(t, "--log-level", "debug")
	assert.FatalIf(t, len(debug) != len(want), "debug steps: got %d, want %d", len(debug), len(want))
	for i, result := range debug {
		assert.Equal(t, result.Step, want[i].Step)
		assert.Equal(t, result.Code, want[i].Code)
		assert.Equal(t, result.Stdout, want[i].Stdout)
	}
	return debug
}

// RenderPersistenceDisabled reports the warning that makes disk cache work unavailable.
func (r Result) RenderPersistenceDisabled() bool {
	return strings.Contains(r.Stderr, "["+manifest.WarnRenderPersistenceDisabled+"]")
}

// KustomizeBuildCount counts builds across all snapshots in this result.
func (r Result) KustomizeBuildCount() int {
	return len(testutil.KustomizeBuildPaths(r.Stderr))
}

// ReconcileWork groups paired work by tree side, owner, and phase. Counts hold attempts and cache service.
func (r Result) ReconcileWork(t *testing.T) map[[3]string][2]int {
	t.Helper()
	decoded, err := testutil.DecodeReconcileWork(r.Stderr)
	assert.NoError(t, err)
	work := make(map[[3]string][2]int)
	for _, row := range decoded.Records {
		key := [3]string{row.Side, row.Owner, row.Phase}
		current := work[key]
		current[0] += row.Attempts
		current[1] += row.CacheService
		if current != ([2]int{}) {
			work[key] = current
		}
	}
	const pairedTrees = 2
	assert.Equal(t, decoded.Summaries, pairedTrees)
	return work
}
