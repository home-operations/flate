package harness

import (
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
)

func (c *Case) checkDebug(t *testing.T, results []Result, want []fluxgen.CLIProperty) {
	t.Helper()
	var debug []Result
	for i := range want {
		p := &want[i]
		if p.Work == nil && len(p.Debug) == 0 {
			continue
		}
		if debug == nil {
			debug = c.debugReplay(t, results)
		}
		if p.Work != nil {
			debug[i].checkPackages(t, p.Work)
		}
		if len(p.Debug) > 0 {
			debug[i].checkDiagnostics(t, results[i].Stderr, p.Debug)
		}
	}
}

func (c *Case) debugReplay(t *testing.T, want []Result) []Result {
	t.Helper()
	steps := make([]string, len(want))
	for i := range want {
		steps[i] = want[i].Step
	}
	// Both ordinary replays already checked diffs. Timestamps belong only to the debug stream.
	debug := c.run(t, []string{"--log-level", "debug"}, measuredReplay, steps...)
	assert.FatalIf(t, len(debug) != len(want), "debug steps: got %d, want %d", len(debug), len(want))
	for i, result := range debug {
		assert.Equal(t, result.Step, want[i].Step)
		assert.Equal(t, result.Code, want[i].Code)
		assert.Equal(t, result.Stdout, want[i].Stdout)
	}
	return debug
}

func (r Result) checkDiagnostics(t *testing.T, normal string, details map[string]bool) {
	t.Helper()
	diagnosticRows := func(stderr string) []string {
		var rows []string
		for line := range strings.SplitSeq(stderr, "\n") {
			if strings.HasPrefix(line, "  ✗") || strings.HasPrefix(line, "    [") ||
				strings.HasPrefix(line, "flate error: ") {
				rows = append(rows, line)
			}
		}
		return rows
	}
	assert.Diff(t, diagnosticRows(r.Stderr), diagnosticRows(normal))
	for _, detail := range slices.Sorted(maps.Keys(details)) {
		assert.FatalIf(t, strings.Contains(normal, detail) || strings.Contains(r.Stderr, detail) != details[detail],
			"%s debug-only detail %q, expected present=%t: %s", r.Step, detail, details[detail], r.Stderr)
	}
}

func (r Result) checkPackages(t *testing.T, want *fluxgen.PackageWork) {
	t.Helper()
	if want.Kustomizations > 0 {
		r.checkSummaryCount(t, "kustomizations", want.Kustomizations)
	}
	if want.Cached.Name != "" && !r.RenderPersistenceDisabled() {
		r.ReconcileWork(t).checkCached(t, r.Step, want.Cached.String())
	}
	if len(want.Idle) != 0 {
		r.ReconcileWork(t).checkIdle(t, want.Idle)
	}
	if len(want.Attempts) != 0 {
		r.ReconcileWork(t).checkAttempts(t, want)
	}
	if want.Discovered > 0 {
		r.checkCheckoutWork(t, want)
	}
	if want.TotalBuilds != nil {
		assert.Equal(t, r.KustomizeBuildCount(), *want.TotalBuilds)
		if *want.TotalBuilds == 0 {
			assert.Equal(t, strings.Count(r.Stderr, `msg="helm: render"`), 0)
		}
	}
	counts := make(map[string]int)
	builds := 0
	for _, path := range testutil.KustomizeBuildPaths(r.Stderr) {
		counts[path]++
		if strings.HasPrefix(path, want.FIFO) {
			builds++
		}
		if want.Excluded != "" && strings.HasPrefix(path, want.Excluded) {
			t.Fatalf("%s built excluded path %q", r.Step, path)
		}
	}
	for path, count := range want.Builds {
		assert.FatalIf(t, counts[path] != count, "%s builds of %q: got %v, want %d", r.Step, path, counts, count)
	}
	if want.FIFO != "" {
		const order = "Warning: Sorting order is set both in 'kustomization.yaml' ('sortOptions') " +
			"and in a CLI flag ('--reorder'). Using the kustomization file over the CLI flag."
		assert.Equal(t, strings.Count(r.Stderr, order), builds)
		assert.FatalIf(
			t,
			strings.Contains(r.Stderr, "kustomize: observe input order"),
			"redundant FIFO observation: %s",
			r.Stderr,
		)
	}
	if want.Accepted.Name != "" {
		producer := `msg="orchestrator: entry accepted" producer=` + want.Accepted.String()
		assert.FatalIf(
			t,
			!strings.Contains(r.Stderr, producer),
			"%s did not accept %s: %s",
			r.Step,
			want.Accepted,
			r.Stderr,
		)
	}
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

func (rs ReconcileRows) checkCached(t *testing.T, step, owner string) {
	t.Helper()
	work := rs.ByOwner()
	for _, side := range []string{"0", "1"} {
		render := work[[3]string{side, owner, string(manifest.WorkKustomize)}]
		cache := work[[3]string{side, owner, string(manifest.WorkCache)}]
		assert.FatalIf(
			t,
			render[0] != 0 || cache[1] == 0,
			"%s side %s %s render work %v, cache work %v",
			step,
			side,
			owner,
			render,
			cache,
		)
	}
}

func (rs ReconcileRows) checkIdle(t *testing.T, owners []manifest.NamedResource) {
	t.Helper()
	for i := range rs {
		row := &rs[i]
		if row.Phase == manifest.WorkAdmission || row.Counts.Attempts == 0 {
			continue
		}
		for _, owner := range owners {
			assert.FatalIf(
				t,
				row.Owner == owner.String(),
				"side %d: %s made %d %s attempts",
				row.Tree.Side,
				owner,
				row.Counts.Attempts,
				row.Phase,
			)
		}
	}
}

func (rs ReconcileRows) checkAttempts(
	t *testing.T,
	want *fluxgen.PackageWork,
) {
	t.Helper()
	actual := rs.ByOwner()
	phases := want.Attempts
	if bootstrap := want.Bootstrap; bootstrap.Name != "" {
		release := testutil.HelmReleaseID(bootstrap.Namespace, bootstrap.Name)
		attempts := func(id manifest.NamedResource, phase manifest.WorkPhase) uint64 {
			var n uint64
			for side := range 2 {
				key := [3]string{strconv.Itoa(side), id.String(), string(phase)}
				n += actual[key][0]
				delete(actual, key)
			}
			return n
		}
		assert.Equal(t, attempts(bootstrap, manifest.WorkKustomize), uint64(1))
		renders := attempts(release, manifest.WorkHelm)
		assert.FatalIf(t, renders > 1, "bootstrap %s rendered %d times", release, renders)
	}
	maps.DeleteFunc(actual, func(k [3]string, _ [2]uint64) bool {
		if k[2] == string(manifest.WorkCache) && want.CacheKind != "" && !strings.HasPrefix(k[1], want.CacheKind+".") {
			return true
		}
		_, observed := phases[manifest.WorkPhase(k[2])]
		return !observed
	})
	expected := make(map[[3]string][2]uint64)
	for phase, owners := range phases {
		for owner, counts := range owners {
			for side, count := range counts {
				if count > 0 {
					expected[[3]string{strconv.Itoa(side), owner.String(), string(phase)}] = [2]uint64{count, 0}
				}
			}
		}
	}
	assert.Diff(t, actual, expected)
}

func (r Result) checkSummaryCount(t *testing.T, field string, n int) {
	t.Helper()
	value := " " + field + "=" + strconv.Itoa(n) + " "
	seen := false
	for line := range strings.Lines(r.Stderr) {
		if testutil.IsReconcileSummary(line) {
			seen = true
			summary, _, _ := strings.Cut(line, " work=")
			assert.FatalIf(t, !strings.Contains(summary+" ", value), "%s expected %s in %s", r.Step, value, summary)
		}
	}
	assert.FatalIf(t, !seen, "%s missing reconcile summary", r.Step)
}

func (r Result) checkCheckoutWork(t *testing.T, want *fluxgen.PackageWork) {
	t.Helper()
	releaseCounts := want.Attempts[manifest.WorkHelm]
	r.checkSummaryCount(t, "helm_releases", len(releaseCounts))
	expected := make(map[string]uint64)
	for release, count := range releaseCounts {
		expected[release.String()] = count[0] + count[1]
	}
	observed := make(map[string]uint64)
	reads := 0
	for line := range strings.Lines(r.Stderr) {
		switch {
		case strings.Contains(line, "discovery: loaded objects") && !strings.Contains(line, " count=0 "):
			reads++
			assert.FatalIf(
				t,
				!strings.Contains(line, " count="+strconv.Itoa(want.Discovered)+" rounds=1 "),
				"discovery work: %s",
				line,
			)
		case strings.Contains(line, "helm: render"):
			_, id, _ := strings.Cut(line, "release=")
			observed[strings.TrimSpace(id)]++
		}
	}
	const snapshots = 2
	assert.Equal(t, reads, snapshots)
	assert.Diff(t, observed, expected)
}
