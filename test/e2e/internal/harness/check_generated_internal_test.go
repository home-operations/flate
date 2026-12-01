package harness

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/fluxgen"
	"github.com/home-operations/flate/pkg/manifest"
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

func TestCompareConflictWarnings_Category(t *testing.T) {
	t.Parallel()
	const warning = "  ⚠ warnings (2)\n" +
		"    [ConflictingProducers] ConfigMap apps/shared-output: unequal output\n" +
		"      [ConflictingProducers] appears in detail\n" +
		"    [Other] mentions [ConflictingProducers] in the message\n"
	for _, tc := range []struct {
		name, stderr string
		want         int
		error        string
	}{
		{name: "no category", stderr: "    [ConflictingProducers] outside the block\n"},
		{name: "exact field", stderr: warning, want: 1},
		{name: "missing warning", stderr: warning, want: 2, error: "observed 1, want 2"},
		{name: "unexpected warning", stderr: warning, error: "observed 1, want 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			expectComparison(t, compareConflictWarnings(tc.stderr, tc.want), tc.error)
		})
	}
}

func TestCheckGeneratedWork_Bounds(t *testing.T) {
	t.Parallel()
	spec := fluxgen.Generate(105, fluxgen.Single)
	allowed := spec.MayRender(fluxgen.Head)[0].String()
	const source = "ExternalArtifact.source.toolkit.fluxcd.io/apps/shared"
	const sibling = "Kustomization.kustomize.toolkit.fluxcd.io/apps/sibling"
	local := testutil.ReconcileRecord{
		Tree: manifest.TreeID{Side: manifest.TreeHead}, Owner: allowed, Source: source, Input: "first",
		Phase: manifest.WorkAcquisition, Counts: manifest.WorkCounts{LocalAcquisitions: 1},
	}
	served := testutil.ReconcileRecord{
		Tree: manifest.TreeID{Side: manifest.TreeHead}, Owner: sibling, Source: source, Input: "second",
		Phase: manifest.WorkAcquisition, Counts: manifest.WorkCounts{CacheService: 1},
	}
	remote := served
	remote.Counts = manifest.WorkCounts{RemoteTransfers: 1}
	baseLocal, baseRemote := local, remote
	baseLocal.Tree.Side, baseRemote.Tree.Side = manifest.TreeBase, manifest.TreeBase
	otherSource := local
	otherSource.Source = "ExternalArtifact.source.toolkit.fluxcd.io/apps/other"
	anonymous := remote
	anonymous.Source = "/"
	anonymous.Counts.LocalAcquisitions = 2
	prepared := remote
	prepared.Phase = manifest.WorkPreparation
	render := testutil.ReconcileRecord{
		Tree: manifest.TreeID{Side: manifest.TreeHead}, Owner: allowed, Input: "first",
		Phase: manifest.WorkKustomize, Counts: manifest.WorkCounts{Attempts: 1},
	}
	entryDiscovery := render
	entryDiscovery.Owner = "/"
	secondRender := render
	secondRender.Phase, secondRender.Input = manifest.WorkHelm, "second"
	unrelated := render
	unrelated.Owner = sibling

	for _, tc := range []struct {
		name, step string
		rows       ReconcileRows
		error      string
	}{
		{
			name: "cache service and excluded rows", step: "diff",
			rows: ReconcileRows{local, served, anonymous, prepared, entryDiscovery, render},
		},
		{name: "one acquisition on each side", step: "diff", rows: ReconcileRows{baseLocal, remote}},
		{name: "independent sources on head", step: "diff", rows: ReconcileRows{local, otherSource}},
		{
			name: "duplicate on head across callers", step: "diff", rows: ReconcileRows{local, remote},
			error: "step diff side head source " + source + " local acquisitions+remote transfers: observed 2, bound 1",
		},
		{
			name: "duplicate on base across callers", step: "diff", rows: ReconcileRows{baseLocal, baseRemote},
			error: "step diff side base source " + source + " local acquisitions+remote transfers: observed 2, bound 1",
		},
		{
			name: "duplicate render across inputs", step: "diff", rows: ReconcileRows{render, secondRender},
			error: "step diff side head owner " + allowed + " kustomize+helm attempts: observed 2, bound 1",
		},
		{
			name: "unrelated render", step: "diff", rows: ReconcileRows{unrelated},
			error: "step diff side head owner " + sibling + " kustomize+helm attempts: observed 1, bound 0",
		},
		{
			name: "restored tree", step: "noop", rows: ReconcileRows{render},
			error: "step noop side head owner " + allowed + " kustomize+helm attempts: observed 1, bound 0",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			expectComparison(t, checkGeneratedWork(tc.step, tc.rows, &spec), tc.error)
		})
	}

	noEdit := fluxgen.Generate(170, fluxgen.Single)
	expectComparison(t, checkGeneratedWork("diff", ReconcileRows{render}, &noEdit),
		"step diff side head owner "+allowed+" kustomize+helm attempts: observed 1, bound 0")

	t.Run("restored repository snapshot", func(t *testing.T) {
		t.Parallel()
		const repository = "GitRepository.source.toolkit.fluxcd.io/flux-system/cluster"
		headAcquisition := local
		headAcquisition.Source = repository
		baseAcquisition := headAcquisition
		baseAcquisition.Tree.Side = manifest.TreeBase
		rows := ReconcileRows{baseAcquisition, headAcquisition}
		assert.NoError(t, checkGeneratedWork("noop", rows, &noEdit))
	})
}
