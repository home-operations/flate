package harness

import (
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/fluxgen"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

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
