package harness

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/fluxgen"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const restoreDiffStep = "noop"

// GeneratedTier binds seeds to the tier that interprets them.
type GeneratedTier struct {
	Name  string
	Tier  fluxgen.Tier
	Seeds []uint64
}

// GeneratedCatalog keeps the full Single and Pair catalogs opt-in to bound the default race run.
func GeneratedCatalog() [2]GeneratedTier {
	single, pair := fluxgen.PerPRSingleSeeds(), fluxgen.PerPRPairSeeds()
	singleSeeds, pairSeeds := single[:], pair[:]
	if os.Getenv("FLATE_TEST_GENERATED_ALL") == "1" {
		singleSeeds = append(singleSeeds, fluxgen.NightlySingleSeeds()...)
		pairSeeds = append(pairSeeds, fluxgen.NightlyPairSeeds()...)
	}
	return [2]GeneratedTier{
		{Name: "Single", Tier: fluxgen.Single, Seeds: singleSeeds},
		{Name: "Pair", Tier: fluxgen.Pair, Seeds: pairSeeds},
	}
}

// CheckGenerated compares CLI results without stored stream expectations.
func CheckGenerated(t *testing.T, spec *fluxgen.Spec, cutoff time.Time) {
	t.Helper()
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(generatedDiagnostic(t, t.Name(), spec))
		}
	})
	if !time.Now().Before(cutoff) {
		t.Fatalf("generated case reached its test cutoff before preparation (seed %d)", spec.Seed)
	}
	name := fmt.Sprintf("seed-%d", spec.Seed)
	prepared := testfixture.PrepareGenerated(t, spec.Write(t))
	c := open(t, name, prepared.Materialize(t, fluxgen.CaseName))
	c.cutoff = cutoff
	results := c.Check(t)
	if len(results) < 2 || results[0].Step != "build" || results[1].Step != "test" {
		t.Fatal("generated case must start with build and test results")
	}
	assert.NoError(t, compareBuildAndTest(results[0], results[1]))
	t.Logf("fixture build/test agreement %s", name)
	assert.NoError(t, compareConflictWarnings(results[0].Stderr, spec.Conflicts()))

	t.Run("work", func(t *testing.T) {
		steps := []string{diffVerb, restoreDiffStep}
		debug := c.run(t, []string{"--log-level", "debug"}, measuredReplay, steps...)
		assert.Equal(t, len(debug), len(steps))
		for _, result := range debug {
			index := slices.IndexFunc(results, func(normal Result) bool { return normal.Step == result.Step })
			assert.FatalIf(t, index < 0, "unexpected debug step %q", result.Step)
			assert.Equal(t, result.Code, results[index].Code)
			assertStream(t, result.Step+" debug stdout", results[index].Stdout, result.Stdout)
			assert.NoError(t, checkGeneratedWork(result.Step, result.ReconcileWork(t), spec))
		}
	})
}

func generatedDiagnostic(t *testing.T, name string, spec *fluxgen.Spec) string {
	t.Helper()
	body, err := json.Marshal(spec)
	assert.NoError(t, err)
	parts := strings.Split(name, "/")
	for i, part := range parts {
		parts[i] = "^" + regexp.QuoteMeta(part) + "$"
	}
	selector := strings.ReplaceAll(strings.Join(parts, "/"), "'", `'\''`)
	return fmt.Sprintf("seed=%d tier=%d, rerun with -run '%s'\nSpec: %s", spec.Seed, spec.Tier, selector, body)
}

func compareBuildAndTest(build, test Result) error {
	if (build.Code == 0) != (test.Code == 0) {
		return fmt.Errorf("build exited %d and test exited %d\nbuild stderr %q\ntest stdout %q",
			build.Code, test.Code, build.Stderr, test.Stdout)
	}
	if build.Code == 0 {
		return nil
	}

	buildOwners, err := failureOwners(build.Stderr)
	if err != nil {
		return fmt.Errorf("build stderr: %w", err)
	}
	testOwners, err := failureOwners(test.Stdout)
	if err != nil {
		return fmt.Errorf("test stdout: %w", err)
	}
	if !maps.Equal(buildOwners, testOwners) {
		return fmt.Errorf("failed owners differ: build %q, test %q",
			slices.Sorted(maps.Keys(buildOwners)), slices.Sorted(maps.Keys(testOwners)))
	}
	return nil
}

func failureOwners(stream string) (map[string]bool, error) {
	// Primary rows have two spaces after the glyph. Verdicts have one.
	prefix := "  " + output.GlyphFail + "  "
	identity := regexp.MustCompile("^([A-Za-z][A-Za-z0-9]*) {2,}([a-z0-9][a-z0-9.-]*/[a-z0-9][a-z0-9.-]*)(  |$)")
	owners := make(map[string]bool)
	for line := range strings.SplitSeq(stream, "\n") {
		row, ok := strings.CutPrefix(line, prefix)
		if !ok {
			continue
		}
		match := identity.FindStringSubmatch(row)
		if match == nil {
			return nil, fmt.Errorf("unrecognized primary failure row %q", line)
		}
		owners[match[1]+" "+match[2]] = true
	}
	if len(owners) == 0 {
		return nil, fmt.Errorf("no primary failure rows in %q", stream)
	}
	return owners, nil
}

// See output.warningsBlock for the header, category field, and detail indentation.
func compareConflictWarnings(stderr string, want int) error {
	const header = "  " + output.GlyphWarn + " warnings ("
	const category = "    [" + manifest.WarnConflictingProducers + "] "
	inWarnings, count := false, 0
	for line := range strings.SplitSeq(stderr, "\n") {
		switch {
		case strings.HasPrefix(line, header):
			inWarnings = true
		case !strings.HasPrefix(line, "    "):
			inWarnings = false
		case inWarnings && strings.HasPrefix(line, category):
			count++
		}
	}
	if count != want {
		return fmt.Errorf(
			"step build side head category %s: observed %d, want %d",
			manifest.WarnConflictingProducers,
			count,
			want,
		)
	}
	return nil
}

func checkGeneratedWork(step string, rows ReconcileRows, spec *fluxgen.Spec) error {
	work := generatedWorkTotals(rows)
	if err := checkGeneratedRenders(step, work.renders, spec); err != nil {
		return err
	}
	if err := checkGeneratedAcquisitions(step, work.acquisitions); err != nil {
		return err
	}
	owner, unchanged := spec.UnchangedArtifactChild()
	if step == diffVerb && unchanged {
		return checkArtifactChildAdmission(step, rows, owner.String())
	}
	return nil
}

func checkArtifactChildAdmission(step string, rows ReconcileRows, owner string) error {
	var visits [2]uint64
	for i := range rows {
		row := &rows[i]
		if row.Phase == manifest.WorkPreparation && row.Input == "admission" && row.Owner == owner {
			visits[row.Tree.Side] += row.Counts.FileEntries
		}
	}
	// Comparing the unchanged declaration needs no file visits for another source's changed input.
	for side, count := range visits {
		if count > 0 {
			return fmt.Errorf("step %s side %s owner %s admission file entries: observed %d, bound 0",
				step, treeSideLabel(manifest.TreeSide(side)), owner, count)
		}
	}
	return nil
}

type generatedWork struct {
	renders      [2]map[string]uint64
	acquisitions map[string][2]uint64
}

func generatedWorkTotals(rows ReconcileRows) generatedWork {
	work := generatedWork{
		renders:      [2]map[string]uint64{make(map[string]uint64), make(map[string]uint64)},
		acquisitions: make(map[string][2]uint64),
	}
	var anonymous manifest.NamedResource
	for i := range rows {
		row := &rows[i]
		switch row.Phase { //nolint:exhaustive // Only engine calls and physical acquisitions have these bounds.
		case manifest.WorkKustomize, manifest.WorkHelm:
			if row.Owner != anonymous.String() && row.Counts.Attempts > 0 {
				work.renders[row.Tree.Side][row.Owner] += row.Counts.Attempts
			}
		case manifest.WorkAcquisition:
			physical := row.Counts.LocalAcquisitions + row.Counts.RemoteTransfers
			if row.Source != anonymous.String() && physical > 0 {
				total := work.acquisitions[row.Source]
				total[row.Tree.Side] += physical
				work.acquisitions[row.Source] = total
			}
		}
	}
	return work
}

func checkGeneratedRenders(step string, renders [2]map[string]uint64, spec *fluxgen.Spec) error {
	sides := [2]fluxgen.Side{manifest.TreeBase: fluxgen.Base, manifest.TreeHead: fluxgen.Head}
	for treeSide, side := range sides {
		allowed := make(map[string]bool)
		if step != restoreDiffStep {
			for _, owner := range spec.MayRender(side) {
				allowed[owner.String()] = true
			}
		}
		for _, owner := range slices.Sorted(maps.Keys(renders[treeSide])) {
			var bound uint64
			if allowed[owner] {
				bound = 1
			}
			if count := renders[treeSide][owner]; count > bound {
				return fmt.Errorf("step %s side %s owner %s kustomize+helm attempts: observed %d, bound %d",
					step, treeSideLabel(manifest.TreeSide(treeSide)), owner, count, bound)
			}
		}
	}
	return nil
}

func checkGeneratedAcquisitions(step string, acquisitions map[string][2]uint64) error {
	for _, source := range slices.Sorted(maps.Keys(acquisitions)) {
		for side, count := range acquisitions[source] {
			if count > 1 {
				return fmt.Errorf("step %s side %s source %s local acquisitions+remote transfers: observed %d, bound 1",
					step, treeSideLabel(manifest.TreeSide(side)), source, count)
			}
		}
	}
	return nil
}

func treeSideLabel(side manifest.TreeSide) string {
	return [...]string{manifest.TreeBase: baseSide, manifest.TreeHead: headSide}[side]
}
