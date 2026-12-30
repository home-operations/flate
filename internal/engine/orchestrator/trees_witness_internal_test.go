package orchestrator

import (
	"encoding/json"
	"errors"
	"maps"
	"path/filepath"
	"slices"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"helm.sh/helm/v4/pkg/chart/common"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func witnessWork(summary manifest.WorkSummary, phase manifest.WorkPhase) map[manifest.NamedResource]uint64 {
	out := make(map[manifest.NamedResource]uint64)
	for recordIndex := range summary {
		record := summary[recordIndex]
		if record.Key.Phase == phase && record.Counts.Attempts != 0 {
			out[record.Key.Owner] += record.Counts.Attempts
		}
	}
	return out
}

type witnessPreparationWork struct {
	counts map[manifest.WorkKey]manifest.WorkCounts
	rows   map[manifest.WorkKey]manifest.WorkSummary
}

func witnessPreparations(summary manifest.WorkSummary) witnessPreparationWork {
	out := witnessPreparationWork{
		counts: make(map[manifest.WorkKey]manifest.WorkCounts),
		rows:   make(map[manifest.WorkKey]manifest.WorkSummary),
	}
	for i := range summary {
		record := &summary[i]
		if record.Key.Phase == manifest.WorkPreparation {
			key := record.Key
			key.Input = ""
			counts := out.counts[key]
			counts.Add(&record.Counts)
			out.counts[key] = counts
			out.rows[key] = append(out.rows[key], *record)
		}
	}
	return out
}

func witnessAdmissions(owners []manifest.NamedResource, namespace string) map[manifest.NamedResource]uint64 {
	a, b := testutil.KustomizationID("apps", "a"), testutil.KustomizationID("apps", "b")
	hr := testutil.HelmReleaseID("apps", "release")
	rs := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      manifest.KindResourceSet,
		Namespace: "apps",
		Name:      "set",
	}
	admission := map[manifest.NamedResource]uint64{
		a: 1, b: 1, hr: 1, rs: 1, manifest.BootstrapSourceID: 1,
		namespaceWitnessAlias(): 1,
		{Group: manifest.FluxKustomizeDomain, Kind: manifest.KindKustomization, Namespace: "\x00", Name: "flux"}: 1,
		{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "vars"}:                                          1,
	}
	for _, owner := range owners {
		switch owner {
		case a:
			admission[manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: namespace, Name: "a-output"}] = 1
		case b:
			admission[manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "b-output"}] = 1
		case hr:
			admission[manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "release-output"}] = 1
			admission[manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindHelmChart,
				Namespace: "apps",
				Name:      "apps-release",
			}] = 1
		case rs:
			admission[manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "set-one"}] = 1
		}
	}
	return admission
}

func assertWitnessSources(t *testing.T, run Rendered) {
	t.Helper()
	alias := namespaceWitnessAlias()
	chart := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindHelmChart,
		Namespace: "apps",
		Name:      "apps-release",
	}
	for recordIndex := range run.Result.Work {
		record := run.Result.Work[recordIndex]
		assert.Equal(t, record.Key.Tree, run.ID)
		assert.Equal(t, record.Counts.RemoteTransfers, uint64(0))
		switch record.Key.Phase {
		case manifest.WorkKustomize:
			source := alias
			if record.Key.Owner == (manifest.NamedResource{}) || record.Key.Owner.ReportHidden() {
				source = manifest.BootstrapSourceID
			}
			assert.Equal(t, record.Key.Source, source)
			assert.Equal(t, record.Key.Input != "", true)
		case manifest.WorkHelm, manifest.WorkPostRender:
			assert.Equal(t, record.Key.Source, chart)
			assert.Equal(t, record.Key.Input != "", true)
		case manifest.WorkEvaluation:
			assert.Equal(t, record.Key.Source, manifest.BootstrapSourceID)
		case manifest.WorkCache:
			source := manifest.BootstrapSourceID
			if record.Key.Owner == testutil.KustomizationID("apps", "a") ||
				record.Key.Owner == testutil.KustomizationID("apps", "b") {
				source = alias
			} else if record.Key.Owner == testutil.HelmReleaseID("apps", "release") {
				source = chart
			}
			assert.Equal(t, record.Key.Source, source)
			assert.Equal(t, record.Key.Input != "", true)
		case manifest.WorkAdmission,
			manifest.WorkPreparation,
			manifest.WorkSubstitution,
			manifest.WorkAcquisition,
			manifest.WorkValidation,
			manifest.WorkIndexDecode,
			manifest.WorkChartDecode:
			continue
		}
	}
}

func testRemovedRequiredInputWork(t *testing.T, name string) {
	t.Helper()
	before := maps.Clone(workWitnessFiles())
	owner := testutil.KustomizationID("apps", "a")
	phase := manifest.WorkKustomize
	var removed []string
	if name == "component" {
		before["apps/a/kustomization.yaml"] = manifesttest.YAML(
			types.Kustomization{Resources: []string{"cm.yaml"}, Components: []string{"../../private"}},
		)
		before["private/kustomization.yaml"] = manifesttest.YAML(
			types.Kustomization{
				APIVersion:        types.ComponentVersion,
				Kind:              types.ComponentKind,
				CommonAnnotations: map[string]string{"private": "yes"},
			},
		)
		removed = []string{"private/kustomization.yaml"}
	} else {
		owner, phase = testutil.HelmReleaseID("apps", "release"), manifest.WorkHelm
		before["charts/demo/Chart.yaml"] = manifesttest.YAML(
			chartv2.Metadata{
				APIVersion:   chartv2.APIVersionV2,
				Name:         "demo",
				Version:      "1.0.0",
				Dependencies: []*chartv2.Dependency{{Name: "child", Version: "1.0.0"}},
			},
		)
		before["charts/demo/charts/child/Chart.yaml"] = manifesttest.ChartMetadata("child", "1.0.0")
		before["charts/demo/charts/child/templates/cm.yaml"] = manifesttest.YAML(
			manifesttest.ConfigMap("apps", "child-output", nil),
		)
		removed = []string{"charts/demo/charts/child/Chart.yaml", "charts/demo/charts/child/templates/cm.yaml"}
	}
	after := maps.Clone(before)
	for _, file := range removed {
		delete(after, file)
	}
	roots := [2]string{testutil.WriteTree(t, before), testutil.WriteTree(t, after)}
	var full [2]*Result
	for side, root := range roots {
		runs, err := renderTreesForTest(t.Context(), t,
			[]Tree{witnessTree(root, manifest.TreeHead)},
			Config{RecordWork: true, Concurrency: 2},
		)
		assert.Equal(t, errors.Is(err, manifest.ErrFlux), side == 1)
		full[side] = runs[0].Result
	}
	var previous []byte
	for repeat := range 2 {
		runs, err := renderTreesForTest(t.Context(), t,
			[]Tree{witnessTree(roots[0], manifest.TreeBase), witnessTree(roots[1], manifest.TreeHead)},
			Config{
				RecordWork:  true,
				Concurrency: 2,
				Selection:   selection.Request{Roots: []manifest.NamedResource{owner}},
			},
		)
		assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
		for side, run := range runs {
			assert.Diff(
				t,
				visibleWitnessOutput(run.Result),
				witnessOutput(full[side], []manifest.NamedResource{owner}),
			)
			want := manifest.WorkCounts{Attempts: 1, Completed: 1}
			if side == 1 {
				want = manifest.WorkCounts{}
			}
			if side == 1 && name == "component" {
				want = manifest.WorkCounts{Attempts: 1, Failures: 1}
			}
			if name == "chart-dependency" && side == 1 {
				preparation := workCounts(run.Result.Work, owner, manifest.WorkPreparation)
				assert.Equal(t, preparation.OwnerPrepares > 0, true)
				assert.Equal(t, preparation.Failures, uint64(1))
			}
			assert.Equal(t, workCounts(run.Result.Work, owner, phase), want)
			assert.Equal(t, len(run.Result.Failed), side)
			assert.Equal(
				t,
				workCounts(run.Result.Work, testutil.KustomizationID("apps", "b"), manifest.WorkKustomize),
				manifest.WorkCounts{},
			)
			evaluation := map[manifest.NamedResource]uint64{}

			assert.Diff(t, witnessWork(run.Result.Work, manifest.WorkEvaluation), evaluation)
			assert.Diff(
				t,
				witnessWork(run.Result.Work, manifest.WorkPostRender),
				map[manifest.NamedResource]uint64{},
			)
			assertWitnessSources(t, run)
		}
		body, err := json.Marshal(
			[][]manifest.DocumentBatch{runs[0].Result.Manifests, runs[1].Result.Manifests},
		)
		assert.NoError(t, err)
		if repeat != 0 {
			assert.Equal(t, string(body), string(previous))
		}
		previous = body
	}
}

func TestRenderTrees_RemovedRequiredInputWork(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"component", "chart-dependency"} {
		t.Run(name, func(t *testing.T) { t.Parallel(); testRemovedRequiredInputWork(t, name) })
	}
}

func witnessTree(root string, side manifest.TreeSide) Tree {
	return Tree{ID: manifest.TreeID{Cluster: ".", Side: side}, RepoRoot: root, Path: filepath.Join(root, "flux")}
}

func witnessOutput(result *Result, owners []manifest.NamedResource) map[manifest.NamedResource][]map[string]any {
	out := visibleWitnessOutput(result)
	for id := range out {
		if !slices.Contains(owners, id) {
			delete(out, id)
		}
	}
	return out
}

func witnessPhaseCounts(
	summary manifest.WorkSummary,
	phase manifest.WorkPhase,
) map[manifest.NamedResource]manifest.WorkCounts {
	out := make(map[manifest.NamedResource]manifest.WorkCounts)
	for recordIndex := range summary {
		record := summary[recordIndex]
		if record.Key.Phase == phase {
			counts := out[record.Key.Owner]
			counts.Add(&record.Counts)
			out[record.Key.Owner] = counts
		}
	}
	return out
}

func witnessApp() *kustomizev1.Kustomization {
	owner := manifesttest.KustomizationFrom("apps", "a", "./apps/a", manifesttest.GitSource("", "cluster"))
	owner.Spec.Interval.Duration = time.Hour
	owner.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: "vars"}},
	}
	return owner
}

func witnessRelease() *helmv2.HelmRelease {
	return &helmv2.HelmRelease{
		Name:      "release",
		Namespace: "apps",
		Spec: helmv2.HelmReleaseSpec{
			Interval: metav1.Duration{Duration: time.Hour},
			Chart: &helmv2.HelmChartTemplate{
				Spec: helmv2.HelmChartTemplateSpec{
					Chart:     "charts/demo",
					SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: sourcev1.GitRepositoryKind, Name: "cluster"},
				},
			},
			Values: manifesttest.JSON(common.Values{"value": "old"}),
		},
	}
}

func editedWitnessRelease() string {
	release := witnessRelease()
	release.Spec.Values = manifesttest.JSON(common.Values{"value": "new"})
	return manifesttest.YAML(release)
}

func witnessResourceSet(value string) *fluxopv1.ResourceSet {
	output := manifesttest.ConfigMap("apps", "set-<< inputs.name >>", map[string]string{"value": "<< inputs.value >>"})
	return &fluxopv1.ResourceSet{
		Name: "set", Namespace: "apps",
		Spec: fluxopv1.ResourceSetSpec{
			Inputs: []fluxopv1.ResourceSetInput{
				manifesttest.SetInput(map[string]any{"name": "one", "value": value}),
			},
			Resources: []*apix.JSON{manifesttest.JSON(output)},
		},
	}
}

func witnessComponent(value string) string {
	return manifesttest.YAML(types.Kustomization{
		APIVersion: types.ComponentVersion, Kind: types.ComponentKind,
		CommonAnnotations: map[string]string{"shared": value},
	})
}

func workWitnessFiles() map[string]string {
	return map[string]string{
		"flux/kustomization.yaml": manifesttest.Resources("a.yaml", "b.yaml", "release.yaml", "set.yaml", "vars.yaml"),

		"flux/a.yaml": manifesttest.YAML(witnessApp()),

		"flux/b.yaml": manifesttest.YAML(
			manifesttest.KustomizationFrom("apps", "b", "./apps/b", manifesttest.GitSource("", "cluster")),
		),

		"flux/vars.yaml": manifesttest.YAML(manifesttest.ConfigMap("apps", "vars", map[string]string{"VALUE": "old"})),

		"flux/release.yaml": manifesttest.YAML(witnessRelease()),

		"flux/set.yaml": manifesttest.YAML(witnessResourceSet("old")),

		"apps/a/kustomization.yaml": manifesttest.YAML(
			types.Kustomization{Resources: []string{"cm.yaml"}, Components: []string{"../../shared"}},
		),

		"apps/a/cm.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("apps", "a-output", map[string]string{"value": "${VALUE}", "image": "busybox:1"}),
		),

		"apps/b/kustomization.yaml": manifesttest.YAML(
			types.Kustomization{Resources: []string{"cm.yaml"}, Components: []string{"../../shared"}},
		),

		"apps/b/cm.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("apps", "b-output", map[string]string{"value": "stable"}),
		),

		"shared/kustomization.yaml": witnessComponent("old"),

		"charts/demo/Chart.yaml": manifesttest.ChartMetadata("demo", "1.0.0"),

		"charts/demo/templates/cm.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("apps", "release-output", map[string]string{"value": "{{ .Values.value }}"}),
		),
	}
}

func visibleWitnessOutput(result *Result) map[manifest.NamedResource][]map[string]any {
	out := outputByParent(result.Manifests)
	for id := range out {
		if id == (manifest.NamedResource{}) || id.ReportHidden() {
			delete(out, id)
		}
	}
	return out
}

func TestRenderTrees_SelectedFailureWork(t *testing.T) {
	t.Parallel()
	files := maps.Clone(workWitnessFiles())
	files["apps/b/kustomization.yaml"] = manifesttest.Resources("missing.yaml")
	root := testutil.WriteTree(t, files)
	a, b := testutil.KustomizationID("apps", "a"), testutil.KustomizationID("apps", "b")
	full, err := renderTreesForTest(t.Context(), t,
		[]Tree{witnessTree(root, manifest.TreeHead)},
		Config{RecordWork: true, Concurrency: 2},
	)
	assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
	for _, tc := range []struct {
		name string
		id   manifest.NamedResource
		fail bool
	}{
		{"unrelated", a, false},
		{"admitted", b, true},
	} {
		t.Run(
			tc.name,
			func(t *testing.T) {
				t.Parallel()
				runs, err := renderTreesForTest(t.Context(), t,
					[]Tree{witnessTree(root, manifest.TreeHead)},
					Config{
						RecordWork:  true,
						Concurrency: 2,
						Selection:   selection.Request{Roots: []manifest.NamedResource{tc.id}},
					},
				)
				assert.Equal(t, errors.Is(err, manifest.ErrFlux), tc.fail)
				result := runs[0].Result
				assert.Diff(
					t,
					visibleWitnessOutput(result),
					witnessOutput(full[0].Result, []manifest.NamedResource{tc.id}),
				)
				counts := workCounts(result.Work, b, manifest.WorkKustomize)
				if tc.fail {
					assert.Equal(t, counts, manifest.WorkCounts{Attempts: 1, Failures: 1})
					assert.Equal(t, len(result.Failed), 1)
				} else {
					assert.Equal(t, counts, manifest.WorkCounts{})
					assert.Equal(t, len(result.Failed), 0)
				}
				assert.Equal(
					t,
					workCounts(result.Work, testutil.HelmReleaseID("apps", "release"), manifest.WorkHelm),
					manifest.WorkCounts{},
				)
			},
		)
	}
}

func witnessAdmissionInput() string {
	var recorder manifest.WorkRecorder
	recorder.Init(&manifest.WorkKey{}, manifest.WorkScope{})
	return recorder.Scope().Admission().Key.Input
}

func assertWitnessPreparations(t *testing.T, got, want map[manifest.WorkKey]manifest.WorkCounts) {
	t.Helper()
	for _, counts := range got {
		assert.Equal(t, counts.Attempts, counts.Completed+counts.Failures)
		assert.Equal(t, counts.OwnerPrepares, counts.Attempts)
	}
	assert.Diff(t, got, want)
}

func witnessCacheLimit(identities int) uint64 {
	// Readiness, membership, and publication can each repeat a cache lookup.
	n := uint64(identities)
	return 3 * (2 + 2*n) * (1 + 8*n)
}

func assertWitnessCacheCounts(
	t *testing.T, got, want *manifest.WorkCounts, limit uint64,
) {
	t.Helper()
	if *want == (manifest.WorkCounts{}) {
		assert.Equal(t, *got, *want)
		return
	}
	if got.Attempts < 1 || got.Attempts > limit {
		t.Errorf("cache attempts=%d, want 1..%d", got.Attempts, limit)
	}
	assert.Equal(t, got.Completed+got.Failures, got.Attempts)
	assert.Equal(t, got.CacheService <= got.Completed, true)
	if want.Completed != 0 {
		assert.Equal(t, got.Completed >= 1, true)
	}
	if want.CacheService != 0 {
		assert.Equal(t, got.CacheService != 0, true)
	}
	assert.Equal(t, got.Failures != 0, want.Failures != 0)
	assert.Equal(t, *got, manifest.WorkCounts{
		Attempts: got.Attempts, Completed: got.Completed, Failures: got.Failures, CacheService: got.CacheService,
	})
}
