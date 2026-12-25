package orchestrator

import (
	"path/filepath"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

const syncRepository = "https://example.invalid/fleet.git"

func TestRenderTrees_GeneratedInstallerUnderNativeEntry(t *testing.T) {
	t.Parallel()
	const file = "flux/instance.yaml"
	const entry = "clusters/test"
	trees := make([]Tree, 2)
	for side, version := range []string{"2.10.1", "2.10.2"} {
		root := testutil.TempDir(t)
		testutil.WriteFile(t, root, ".sourceignore", "docs/\n")
		testutil.WriteFile(t, root, entry+"/kustomization.yaml", manifesttest.Resources("entry.yaml"))
		owner := manifesttest.KustomizationFrom(
			"fleet",
			"<< inputs.cluster >>-flux",
			"./flux",
			manifesttest.GitSource("", "fleet-main"),
		)
		owner.Spec.Interval.Duration = 30 * time.Minute
		owner.Spec.Prune = true
		testutil.WriteFile(
			t,
			root,
			entry+"/entry.yaml",
			manifesttest.Manifests(
				&sourcev1.GitRepository{
					Name:      "fleet-main",
					Namespace: "fleet",
					Spec: sourcev1.GitRepositorySpec{
						Interval:  metav1.Duration{Duration: time.Minute},
						URL:       "https://example.invalid/fleet.git",
						Reference: &sourcev1.GitRepositoryRef{Branch: "main"},
					},
				},
				&fluxopv1.ResourceSet{
					Name:      "clusters",
					Namespace: "fleet",
					Spec: fluxopv1.ResourceSetSpec{
						Inputs: []fluxopv1.ResourceSetInput{{"cluster": manifesttest.JSON("test")}},
						ResourcesTemplate: manifesttest.Manifests(
							owner,
						),
					},
				},
			),
		)
		testutil.WriteFile(t, root, file, manifesttest.YAML(syncInstance(version, entry)))
		trees[side] = syncTree(t, root, entry, manifest.TreeSide(side))
	}
	for _, changed := range []bool{false, true} {
		if changed {
			pairSyncTrees(t, trees, file)
		}
		runs, err := renderTreesForTest(t.Context(), t, trees, Config{
			Concurrency: 2, Selection: selection.Request{Changed: changed},
		})
		assert.NoError(t, err)
		for side, version := range []string{"2.10.1", "2.10.2"} {
			assert.NoError(t, runs[side].Err)
			instance := syncDocument(t, runs[side].Result.Manifests, "FluxInstance", "flux")
			assert.Equal(t, instance["distribution"].(map[string]any)["version"], any(version))
		}
	}
}

func TestRenderTrees_SelfSyncDeclaration(t *testing.T) {
	t.Parallel()
	kind := []manifest.NamedResource{testutil.KustomizationID("", "")}
	named := []manifest.NamedResource{testutil.KustomizationID("flux-system", "flux-system")}
	for _, tc := range []syncCase{
		{name: "all", entry: "kubernetes"},
		{name: "kind", entry: "kubernetes", roots: kind},
		{name: "below sync", entry: "kubernetes/apps"},
		{name: "named below sync", entry: "kubernetes/apps", roots: named},
		{name: "helm kind", entry: "kubernetes", roots: kind, helm: true},
		{name: "helm named", entry: "kubernetes", roots: named, helm: true, build: true},
		{name: "filtered namespace package", entry: "kubernetes/apps/flux-system", helm: true, build: true},
		{name: "patched source", entry: "kubernetes/apps/flux-system", helm: true, build: true, patch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			intervals := []time.Duration{time.Hour, 2 * time.Hour}
			if tc.build {
				intervals = intervals[:1]
			}
			trees := tc.trees(t, intervals)
			runs, err := renderTreesForTest(t.Context(), t, trees, Config{
				Concurrency: 2, Selection: selection.Request{Changed: !tc.build, Roots: tc.roots},
			})
			assert.NoError(t, err)
			batchesBySide := syncOutput(t, runs, tc.roots)
			for i, interval := range intervals {
				batches := batchesBySide[i]
				if tc.build && len(tc.roots) == 0 {
					syncDocument(t, batches, "FluxInstance", "flux")
					syncDocument(t, batches, "HelmRelease", "flux-instance")
					syncDocument(t, batches, "GitRepository", "flux-system")
					syncDocument(t, batches, "Kustomization", "flux-instance")
					syncDocument(t, batches, "Kustomization", "flux-system")
					continue
				}
				spec := syncDocument(t, batches, "Kustomization", "demo")
				assert.Equal(t, spec["interval"], any(interval.String()))
			}
		})
	}
}

type syncCase struct {
	name, entry        string
	roots              []manifest.NamedResource
	helm, build, patch bool
}

func (tc syncCase) trees(t *testing.T, intervals []time.Duration) []Tree {
	t.Helper()
	trees := make([]Tree, len(intervals))
	for i, interval := range intervals {
		root := testutil.TempDir(t)
		if tc.helm {
			writeSyncChart(t, root, tc.patch)
		}
		writeSyncInstaller(t, root, interval, tc.helm)
		side := manifest.TreeHead
		if !tc.build {
			side = manifest.TreeSide(i)
		}
		trees[i] = syncTree(t, root, tc.entry, side)
	}
	if !tc.build {
		pairSyncTrees(t, trees, "kubernetes/apps/default/demo/ks.yaml")
	}
	return trees
}

func syncOutput(t *testing.T, runs []Rendered, roots []manifest.NamedResource) [][]manifest.DocumentBatch {
	t.Helper()
	batches := make([][]manifest.DocumentBatch, len(runs))
	if len(roots) == 0 {
		for i := range runs {
			batches[i] = runs[i].Result.Manifests
		}
		return batches
	}
	selected, projection := Select(runs, nil, roots, nil)
	assert.NoError(t, projection.Selected)
	for i := range selected {
		batches[i] = selected[i].Manifests
	}
	return batches
}

func syncTree(t *testing.T, root, entry string, side manifest.TreeSide) Tree {
	t.Helper()
	return Tree{
		RepoRoot: root, Path: filepath.Join(root, entry), SelfURLs: []string{syncRepository},
		ID: manifest.TreeID{Cluster: ".", Side: side}, Input: testDirectoryInput(t, root),
	}
}

func pairSyncTrees(t *testing.T, trees []Tree, file string) {
	t.Helper()
	changes := detectChanges(t, []string{file}, []string{file})
	for i := range trees {
		trees[i].ExternalChanges, trees[i].BaseInput = changes, trees[1-i].Input
	}
}

func syncDocument(t *testing.T, batches []manifest.DocumentBatch, kind, name string) map[string]any {
	t.Helper()
	for _, batch := range batches {
		for _, doc := range batch.Documents {
			metadata, _ := doc["metadata"].(map[string]any)
			if doc["kind"] == kind && metadata["name"] == name {
				spec, _ := doc["spec"].(map[string]any)
				return spec
			}
		}
	}
	t.Fatalf("missing %s/%s in %d batches", kind, name, len(batches))
	return nil
}

func syncInstance(version, path string) *fluxopv1.FluxInstance {
	return &fluxopv1.FluxInstance{Name: "flux", Namespace: "flux-system", Spec: fluxopv1.FluxInstanceSpec{
		Distribution: fluxopv1.Distribution{Version: version, Registry: "ghcr.io/fluxcd"},
		Sync: &fluxopv1.Sync{
			Kind: sourcev1.GitRepositoryKind,
			URL:  syncRepository,
			Ref:  "refs/heads/main",
			Path: path,
		},
	}}
}

func writeSyncInstaller(t *testing.T, root string, interval time.Duration, helm bool) {
	t.Helper()
	const installer = "kubernetes/apps/flux-system/flux-instance"
	const app = "kubernetes/apps/default/demo"

	testutil.WriteFile(
		t,
		root,
		"kubernetes/apps/default/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "default", Resources: []string{"demo/ks.yaml"}}),
	)
	demo := manifesttest.KustomizationFrom(
		"default",
		"demo",
		"./"+app+"/app",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	demo.Spec.Interval.Duration = interval
	demo.Spec.TargetNamespace = demo.Namespace
	testutil.WriteFile(t, root, app+"/ks.yaml", manifesttest.YAML(demo))
	testutil.WriteFile(t, root, app+"/app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, root, app+"/app/cm.yaml", manifesttest.ConfigMap("", "demo", nil))
	testutil.WriteFile(
		t,
		root,
		"kubernetes/apps/flux-system/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "flux-system", Resources: []string{"flux-instance/ks.yaml"}}),
	)
	dir := installer
	if helm {
		dir += "/app"
		testutil.WriteFile(t, root, dir+"/kustomization.yaml", manifesttest.Resources("helmrelease.yaml"))
	} else {
		testutil.WriteFile(t, root, dir+"/kustomization.yaml", manifesttest.Resources("instance.yaml"))
		testutil.WriteFile(t, root, dir+"/instance.yaml", manifesttest.YAML(syncInstance("2.x", "kubernetes")))
	}
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"flux-instance",
		"./"+dir,
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	owner.Spec.Interval.Duration = time.Hour
	owner.Spec.TargetNamespace = "flux-system"
	testutil.WriteManifests(t, root, installer+"/ks.yaml", owner)
}

func writeSyncChart(t *testing.T, root string, patch bool) {
	t.Helper()
	const dir = "kubernetes/apps/flux-system/flux-instance/app"
	values := syncInstance("2.x", "kubernetes")
	release := &helmv2.HelmRelease{Name: "flux-instance", Spec: helmv2.HelmReleaseSpec{
		Interval: metav1.Duration{Duration: time.Hour},
		Chart: &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{
			Chart: "./charts/flux-instance",
			SourceRef: &helmv2.CrossNamespaceObjectReference{
				Kind:      sourcev1.GitRepositoryKind,
				Name:      "flux-system",
				Namespace: "flux-system",
			},
		}},
		Values: manifesttest.JSON(map[string]*fluxopv1.Sync{"sync": values.Spec.Sync}),
	}}
	testutil.WriteFile(t, root, dir+"/helmrelease.yaml", manifesttest.YAML(release))
	testutil.WriteFile(
		t,
		root,
		"charts/flux-instance/Chart.yaml",
		manifesttest.ChartMetadata("flux-instance", "1.0.0"),
	)
	instance := syncInstance("2.x", "{{ .Values.sync.path }}")
	if patch {
		instance.Spec.Kustomize = &fluxopv1.Kustomize{Patches: []fluxpatch.Patch{
			{
				Target: &fluxpatch.Selector{Kind: sourcev1.GitRepositoryKind, Name: "flux-system"},
				Patch: manifesttest.YAML(
					[]fluxpatch.JSON6902{{Op: "add", Path: "/spec/ignore", Value: manifesttest.JSON("docs/")}},
				),
			},
		}}
	} else {
		testutil.WriteFile(t, root, ".sourceignore", "docs/\n")
	}
	testutil.WriteFile(t, root, "charts/flux-instance/templates/instance.yaml", manifesttest.YAML(instance))
}
