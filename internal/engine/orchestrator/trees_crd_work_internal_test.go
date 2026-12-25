package orchestrator

import (
	"encoding/json"
	"errors"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	corev1 "k8s.io/api/core/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type crdOutput struct {
	selected map[manifest.NamedResource][]map[string]any
	literal  map[manifest.NamedResource][]map[string]any
}

func crdSelectionOutput(t *testing.T, tc crdSelectionCase, cfgValue *Config) crdOutput {
	t.Helper()
	cfg := *cfgValue
	hr := testutil.HelmReleaseID("apps", "selected")
	unrelated := manifest.NamedResource{
		Group: manifest.FluxOperatorDomain, Kind: manifest.KindResourceSet, Namespace: "other", Name: "unrelated",
	}
	widget := manifest.NamedResource{
		Group:     "fixture.example",
		Kind:      "Widget",
		Namespace: "other",
		Name:      "missing-widget",
	}
	full, fullErr := renderTreesForTest(t.Context(), t, []Tree{crdWorkTree(t, tc.present, tc.foreign)}, cfg)
	assert.Equal(t, errors.Is(fullErr, manifest.ErrFlux), true)
	assert.Equal(t, len(full), 1)
	assert.Diff(t, full[0].Result.Blocked[unrelated], []manifest.NamedResource{widget})
	want := witnessOutput(full[0].Result, []manifest.NamedResource{hr})
	literal := map[manifest.NamedResource][]map[string]any{}
	if tc.success {
		literal[hr] = []map[string]any{
			manifesttest.Document(
				&corev1.ConfigMap{
					Data: map[string]string{"value": "rendered"},
					Labels: map[string]string{
						"helm.toolkit.fluxcd.io/name":      "selected",
						"helm.toolkit.fluxcd.io/namespace": "apps",
					},
					Name:      "selected-output",
					Namespace: "apps",
				},
			),
		}
	}
	assert.Diff(t, want, literal)
	return crdOutput{selected: want, literal: literal}
}

func crdWorkTree(t *testing.T, present, foreign bool) Tree {
	t.Helper()
	root := testutil.TempDir(t)
	resources := []string{"selected.yaml", "unrelated.yaml"}
	if present {
		resources = append(resources, "crd.yaml")
		testutil.WriteManifests(t, root, "apps/crd.yaml", helmReleaseCRD())
	}
	testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources(resources...))
	testutil.WriteFile(t, root, "flux/kustomization.yaml", manifesttest.Resources("source.yaml", "owner.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"flux/owner.yaml",
		manifesttest.KustomizationFrom("apps", "owner", "./apps", manifesttest.GitSource("", "cluster")),
	)
	testutil.WriteFile(
		t,
		root,
		"flux/source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("apps", "cluster", "https://fixture.invalid/crd-work"),
		),
	)
	selected := manifesttest.YAML(
		&fluxopv1.ResourceSet{
			Name:      "selected",
			Namespace: "apps",
			Spec: fluxopv1.ResourceSetSpec{
				DependsOn: []fluxopv1.Dependency{
					{
						APIVersion: "apiextensions.k8s.io/v1",
						Kind:       "CustomResourceDefinition",
						Name:       "helmreleases.helm.toolkit.fluxcd.io",
					},
				},
				Resources: []*apix.JSON{
					manifesttest.JSON(
						&sourcev1.HelmChart{
							Name:      "generated",
							Namespace: "apps",
							Spec: sourcev1.HelmChartSpec{
								Chart: "charts/demo",
								SourceRef: sourcev1.LocalHelmChartSourceReference{
									Kind: sourcev1.GitRepositoryKind,
									Name: "cluster",
								},
							},
						},
					),
					manifesttest.JSON(
						&helmv2.HelmRelease{
							Name:      "selected",
							Namespace: "apps",
							Spec: helmv2.HelmReleaseSpec{
								ReleaseName: "selected",
								ChartRef: &helmv2.CrossNamespaceSourceReference{
									Kind: sourcev1.HelmChartKind,
									Name: "generated",
								},
							},
						},
					),
				},
			},
		},
	)
	if foreign {
		selected = strings.Replace(selected, "apiVersion: apiextensions.k8s.io/v1", "apiVersion: fixture.example/v1", 1)
	}
	testutil.WriteFile(t, root, "apps/selected.yaml", selected)
	testutil.WriteManifests(
		t,
		root,
		"apps/unrelated.yaml",
		&fluxopv1.ResourceSet{
			Name:      "unrelated",
			Namespace: "other",
			Spec: fluxopv1.ResourceSetSpec{
				DependsOn: []fluxopv1.Dependency{
					{APIVersion: "fixture.example/v1", Kind: "Widget", Name: "missing-widget"},
				},
				Resources: []*apix.JSON{manifesttest.JSON(manifesttest.ConfigMap("other", "unrelated-output", nil))},
			},
		},
	)
	testutil.WriteFile(t, root, "charts/demo/Chart.yaml", manifesttest.ChartMetadata("demo", "1.0.0"))
	testutil.WriteManifests(
		t,
		root,
		"charts/demo/templates/cm.yaml",
		manifesttest.ConfigMap("apps", "selected-output", map[string]string{"value": "rendered"}),
	)
	return Tree{
		ID:       manifest.TreeID{Cluster: "crd-cluster", Side: manifest.TreeHead},
		Path:     filepath.Join(root, "flux"),
		RepoRoot: root,
		SelfURLs: []string{"https://fixture.invalid/crd-work"},
	}
}

func TestRenderTrees_CRDSelectionWork(t *testing.T) {
	t.Parallel()
	for _, tc := range []crdSelectionCase{
		{name: "strict absent"},
		{name: "allowed absent", allowed: true, success: true},
		{name: "present", present: true, success: true},
		{name: "foreign group", allowed: true, present: true, foreign: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testCRDSelectionWork(t, tc)
		})
	}
}

func crdSelectionWork(treeValue *Tree, success bool) map[manifest.WorkKey]manifest.WorkCounts {
	tree := *treeValue

	rs := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      manifest.KindResourceSet,
		Namespace: "apps",
		Name:      "selected",
	}
	hr := testutil.HelmReleaseID("apps", "selected")
	ks := testutil.KustomizationID("apps", "owner")
	source := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "cluster",
	}
	chart := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindHelmChart,
		Namespace: "apps",
		Name:      "generated",
	}
	wantWork := map[manifest.WorkKey]manifest.WorkCounts{
		{Tree: tree.ID, Source: manifest.BootstrapSourceID, Phase: manifest.WorkAcquisition}: {
			Attempts: 1, Completed: 1, LocalAcquisitions: 1,
		},
		{Tree: tree.ID, Owner: ks, Source: source, Phase: manifest.WorkCache}: {
			Attempts:  1,
			Completed: 1,
		},
		{Tree: tree.ID, Owner: ks, Source: source, Phase: manifest.WorkKustomize}: {Attempts: 1, Completed: 1},
	}
	if success {
		wantWork[manifest.WorkKey{
			Tree: tree.ID, Owner: rs, Source: manifest.BootstrapSourceID, Phase: manifest.WorkEvaluation,
		}] = manifest.WorkCounts{Attempts: 1, Completed: 1}
		wantWork[manifest.WorkKey{Tree: tree.ID, Owner: hr, Source: chart, Phase: manifest.WorkHelm}] = manifest.WorkCounts{
			Attempts:  1,
			Completed: 1,
		}
		wantWork[manifest.WorkKey{Tree: tree.ID, Owner: hr, Source: chart, Phase: manifest.WorkCache}] = manifest.WorkCounts{
			Attempts:  1,
			Completed: 1,
		}
	}
	return wantWork
}

type crdSelectionCase struct {
	name                               string
	allowed, present, foreign, success bool
}

func assertCRDSelectionWork(t *testing.T, treeValue *Tree, result *Result, tc crdSelectionCase) {
	t.Helper()
	tree := *treeValue
	rs := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      manifest.KindResourceSet,
		Namespace: "apps",
		Name:      "selected",
	}
	unrelated := manifest.NamedResource{Group: rs.Group, Kind: rs.Kind, Namespace: "other", Name: "unrelated"}
	hr := testutil.HelmReleaseID("apps", "selected")
	ks := testutil.KustomizationID("apps", "owner")
	entry := testutil.KustomizationID("\x00", "flux")
	source := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "cluster",
	}
	chart := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindHelmChart,
		Namespace: "apps",
		Name:      "generated",
	}
	crd := manifest.NamedResource{
		Group: apix.GroupName,
		Kind:  manifest.KindCustomResourceDefinition,
		Name:  "helmreleases.helm.toolkit.fluxcd.io",
	}
	actual := map[manifest.WorkKey]manifest.WorkCounts{}
	admissions := map[manifest.NamedResource]uint64{
		manifest.BootstrapSourceID: 1, entry: 1, ks: 1, source: 1, rs: 1, unrelated: 1,
	}
	if tc.present {
		admissions[crd] = 1
	}
	if tc.success {
		admissions[chart], admissions[hr] = 1, 1
		admissions[manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "selected-output"}] = 1
	}
	assert.Diff(t, witnessWork(result.Work, manifest.WorkAdmission), admissions)
	for recordIndex := range result.Work {
		record := &result.Work[recordIndex]
		assert.Equal(t, record.Key.Tree, tree.ID)
		assert.Equal(t, record.Counts.RemoteTransfers, uint64(0))
		if record.Key.Phase == manifest.WorkAdmission {
			assert.Equal(t, record.Counts, manifest.WorkCounts{Attempts: 1, Completed: 1})
		}
		if record.Key.Phase == manifest.WorkAcquisition {
			assert.Equal(t, record.Key.Input, tree.RepoRoot)
		}
		switch string(record.Key.Phase) {
		case string(manifest.WorkEvaluation),
			string(manifest.WorkKustomize),
			string(manifest.WorkHelm),
			string(manifest.WorkAcquisition),
			string(manifest.WorkCache):
			key := record.Key
			key.Input = ""
			if key.Phase == manifest.WorkEvaluation {
				assert.Equal(t, record.Key.Input, "")
			} else {
				assert.Equal(t, record.Key.Input != "", true)
			}
			counts := actual[key]
			counts.Add(&record.Counts)
			actual[key] = counts
		}
	}
	assert.Diff(t, actual, crdSelectionWork(&tree, tc.success))
}

func testCRDSelectionWork(t *testing.T, tc crdSelectionCase) {
	t.Helper()
	rs := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      manifest.KindResourceSet,
		Namespace: "apps",
		Name:      "selected",
	}
	hr := testutil.HelmReleaseID("apps", "selected")
	chart := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindHelmChart,
		Namespace: "apps",
		Name:      "generated",
	}
	crd := manifest.NamedResource{
		Group: apix.GroupName,
		Kind:  manifest.KindCustomResourceDefinition,
		Name:  "helmreleases.helm.toolkit.fluxcd.io",
	}
	cfg := Config{RecordWork: true, Concurrency: 2}
	if tc.allowed {
		cfg.AllowMissingKinds = []string{manifest.KindCustomResourceDefinition}
	}
	crdSelectionOutputResult := crdSelectionOutput(t, tc, &cfg)
	want, literal := crdSelectionOutputResult.selected, crdSelectionOutputResult.literal
	dependency := crd
	if tc.foreign {
		dependency.Group, dependency.Namespace = "fixture.example", "apps"
	}
	blocked := map[manifest.NamedResource][]manifest.NamedResource{}
	var failures []manifest.NamedResource
	if !tc.success {
		blocked[rs] = []manifest.NamedResource{dependency}
		failures = []manifest.NamedResource{rs}
	}
	var warnings []manifest.Warning
	if tc.allowed && !tc.present {
		warnings = []manifest.Warning{{
			Resource: crd, Subject: manifest.DiagnosticFor(crd, nil), Related: []manifest.NamedResource{rs},
			Category: manifest.WarnMissingCRD,
			Count:    1,
			Message:  "CRD " + crd.String() + " absent from offline inputs; accepted for " + rs.String(),
		}}
	}
	cfg.Selection.Roots = []manifest.NamedResource{{Group: hr.Group, Kind: hr.Kind, Namespace: "apps"}}
	var previous []byte
	for repeat := range 2 {
		tree := crdWorkTree(t, tc.present, tc.foreign)
		runs, runErr := renderTreesForTest(t.Context(), t, []Tree{tree}, cfg)
		assert.Equal(t, errors.Is(runErr, manifest.ErrFlux), !tc.success)
		assert.Equal(t, len(runs), 1)
		result := runs[0].Result
		assert.Diff(t, slices.SortedFunc(maps.Keys(result.Failed), manifest.NamedResource.Compare), failures)
		assert.Diff(t, result.Blocked, blocked)
		assert.Diff(t, result.Warnings, warnings)
		for _, info := range result.Failed {
			assert.Equal(t, info.Status, store.StatusFailed)
		}
		projectedResults0, projectionErrors0 := Select(runs, runErr, cfg.Selection.Roots, nil)
		selected, selectedErr, remainder := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
		assert.NoError(t, selectedErr)
		assert.NoError(t, remainder)
		assert.Diff(t, outputByParent(selected[0].Manifests), want)
		assert.Diff(t, outputByParent(selected[0].Manifests), literal)
		assert.Diff(
			t,
			slices.SortedFunc(maps.Keys(selected[0].Failed), manifest.NamedResource.Compare),
			[]manifest.NamedResource(nil),
		)
		assert.Diff(t, selected[0].Warnings, warnings)
		assert.Equal(t, len(selected[0].Objects), len(literal))
		if tc.success {
			assert.Equal(t, selected[0].Objects[0].Named(), hr)
			assert.Equal(t, runs[0].store.GetObject(chart) != nil, true)
		}
		assertCRDSelectionWork(t, &tree, result, tc)
		var documents []map[string]any
		for _, batch := range selected[0].Manifests {
			documents = append(documents, batch.Documents...)
		}
		body, err := json.Marshal(documents)
		assert.NoError(t, err)
		if repeat != 0 {
			assert.Equal(t, string(body), string(previous))
		}
		previous = body
	}
}
