package harness

import (
	"strconv"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

// RunWithWork compares the complete fixture results before reading a fresh debug replay.
func (c *Case) RunWithWork(t *testing.T) []Result {
	t.Helper()
	want := c.Check(t)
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

// ReconcileRows keeps individual source and input identities available for work assertions.
type ReconcileRows []testutil.ReconcileRecord

// ReconcileWork requires two summaries even when one side does no work.
func (r Result) ReconcileWork(t *testing.T) ReconcileRows {
	t.Helper()
	decoded, err := testutil.DecodeReconcileWork(r.Stderr)
	assert.NoError(t, err)
	const pairedTrees = 2
	assert.Equal(t, decoded.Summaries, pairedTrees)
	return decoded.Records
}

// ByOwner projects attempts and cache service for owner-level fixture assertions.
func (rs ReconcileRows) ByOwner() map[[3]string][2]uint64 {
	work := make(map[[3]string][2]uint64)
	for i := range rs {
		row := &rs[i]
		key := [3]string{strconv.Itoa(int(row.Tree.Side)), row.Owner, string(row.Phase)}
		current := work[key]
		current[0] += row.Counts.Attempts
		current[1] += row.Counts.CacheService
		if current != ([2]uint64{}) {
			work[key] = current
		}
	}
	return work
}
