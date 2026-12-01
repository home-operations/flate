package harness

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/fluxgen"
)

func TestGeneratedDiagnostic_Rerun(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, target, sibling, pattern string
	}{
		{
			name: "seeded", target: "TestE2E_Generated/Single/10", sibling: "TestE2E_Generated/Single/101",
			pattern: `^TestE2E_Generated$/^Single$/^10$`,
		},
		{
			name: "saved", target: "TestE2E_GeneratedRegressions/123.4", sibling: "TestE2E_GeneratedRegressions/123.45",
			pattern: `^TestE2E_GeneratedRegressions$/^123\.4$`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			spec := fluxgen.Generate(174, fluxgen.Single)
			log := generatedDiagnostic(t, tc.target, &spec)
			message, body, found := strings.Cut(log, "\nSpec: ")
			assert.FatalIf(t, !found, "missing spec in %q", log)
			const prefix = "seed=174 tier=1, rerun with -run '"
			assert.Equal(t, message, prefix+tc.pattern+"'")
			parts := strings.Split(strings.TrimSuffix(strings.TrimPrefix(message, prefix), "'"), "/")
			target, sibling := strings.Split(tc.target, "/"), strings.Split(tc.sibling, "/")
			assert.Equal(t, len(parts), len(target))
			for i, part := range parts {
				pattern := regexp.MustCompile(part)
				assert.Equal(t, pattern.MatchString(target[i]), true)
				if target[i] != sibling[i] {
					assert.Equal(t, pattern.MatchString(sibling[i]), false)
				}
			}
			var restored fluxgen.Spec
			assert.NoError(t, json.Unmarshal([]byte(body), &restored))
			if diff := cmp.Diff(spec, restored); diff != "" {
				t.Fatalf("logged spec differs (-want +got):\n%s", diff)
			}
		})
	}
}

func TestCompareBuildAndTest_FailedOwners(t *testing.T) {
	t.Parallel()
	build := Result{
		Code: 1,
		Stderr: "  ✗  Kustomization  apps/demo  missing input\n" +
			"         blocks apps/consumer\n" +
			"  ✗  ConfigMap  apps/settings  not found\n" +
			"         required by apps/consumer\n\n  ✗ 2 failed · 1 blocked\n",
	}
	roster := "  ✗  ConfigMap      apps/settings  not found\n" +
		"  ✗  Kustomization  apps/demo      missing input\n" +
		"  ⊘  Kustomization  apps/consumer  blocked by apps/demo\n\n  ✗ 0 passed · 2 failed · 1 blocked   <DUR>\n"
	for _, tc := range []struct {
		name  string
		test  Result
		error string
	}{
		{name: "same owners in a different order", test: Result{Code: 1, Stdout: roster}},
		{name: "different name", test: Result{Code: 1, Stdout: strings.Replace(roster, "apps/demo", "apps/other", 1)}, error: "failed owners differ"},
		{name: "same name and different kind", test: Result{Code: 1, Stdout: strings.Replace(roster, "Kustomization  apps/demo", "HelmRelease    apps/demo", 1)}, error: "failed owners differ"},
		{name: "unknown primary row", test: Result{Code: 1, Stdout: roster + "  ✗  entry  path \"flux\"\n"}, error: "unrecognized primary failure row"},
		{name: "verdict alone", test: Result{Code: 1, Stdout: "  ✗ 0 passed · 1 failed   <DUR>\n"}, error: "no primary failure rows"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			expectComparison(t, compareBuildAndTest(build, tc.test), tc.error)
		})
	}
}

func TestCompareBuildAndTest_ExitSuccess(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		build     int
		test      int
		wantError string
	}{
		{name: "both succeeded"},
		{name: "only build failed", build: 1, wantError: "build exited 1 and test exited 0"},
		{name: "only test failed", test: 1, wantError: "build exited 0 and test exited 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			expectComparison(t, compareBuildAndTest(Result{Code: tc.build}, Result{Code: tc.test}), tc.wantError)
		})
	}
}
