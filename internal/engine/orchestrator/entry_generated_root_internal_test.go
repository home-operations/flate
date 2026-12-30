package orchestrator

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestReview_GeneratedRootRepairsStandaloneDocument(t *testing.T) {
	t.Parallel()
	const apps = "kubernetes/apps"
	const media = apps + "/media"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		helmRelease := &unstructured.Unstructured{
			Object: manifesttest.Document(&helmv2.HelmRelease{Name: "repaired", Namespace: "media"}),
		}
		helmRelease.Object["spec"] = "placeholder"
		_, _ = w.Write([]byte(manifesttest.YAML(helmRelease)))
	}))
	t.Cleanup(server.Close)
	for _, tc := range []struct {
		name, path string
		literal    bool
	}{
		{name: "equal", path: apps},
		{name: "descendant", path: media},
		{name: "literal", path: media, literal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			repo := scopedInstance(t)
			resources := []string{server.URL + "/release.yaml"}
			if !tc.literal {
				resources = append([]string{"flux-instance.yaml"}, resources...)
			}
			testutil.WriteFile(t, repo, media+"/kustomization.yaml", manifesttest.Resources(resources...))
			testutil.WriteFile(
				t,
				repo,
				apps+"/kustomization.yaml",
				manifesttest.YAML(
					types.Kustomization{
						Resources: []string{"media"},
						Patches: []types.Patch{
							{
								Target: &types.Selector{Kind: helmv2.HelmReleaseKind, Name: "repaired"},
								Patch: manifesttest.JSONPatch(
									"replace",
									"/spec",
									json.RawMessage(manifesttest.MergePatch(&helmv2.HelmReleaseSpec{
										Suspend: true,
										ChartRef: &helmv2.CrossNamespaceSourceReference{
											Kind: sourcev1.OCIRepositoryKind,
											Name: "unused",
										},
									})),
								),
							},
						},
					},
				),
			)
			runs, err := renderTreesForTest(t.Context(), t, []Tree{{
				ID:       manifest.TreeID{Cluster: "."},
				RepoRoot: repo,
				Path:     filepath.Join(repo, tc.path),
				Input:    testDirectoryInput(t, repo),
				SelfURLs: []string{"https://github.com/example/fleet.git"},
			}}, Config{Concurrency: 2})
			if tc.literal {
				assert.FatalIf(t, err == nil || !strings.Contains(err.Error(), "HelmRelease decode:"),
					"literal package lost its document error: %v", err)
				return
			}
			assert.NoError(t, err)
			assert.FatalIf(t, len(runs) != 1 || runs[0].Result == nil, "missing render result: %v", runs)
			root := testutil.KustomizationID("flux-system", "flux-system")
			assert.Equal(t, runs[0].entryBinding.Producer, root)
			for _, doc := range outputByParent(runs[0].Result.Manifests)[root] {
				if manifest.DocIdentity(doc) == testutil.HelmReleaseID("media", "repaired") {
					assert.Diff(t, doc["spec"], map[string]any{
						"suspend":  true,
						"chartRef": map[string]any{"kind": sourcev1.OCIRepositoryKind, "name": "unused"},
					})
					return
				}
			}
			t.Fatal("accepted root output omitted the repaired HelmRelease")
		})
	}
}

func testGeneratedRootOverlapDiff(t *testing.T, order [2]int, self string) {
	t.Helper()
	const syncPath = "clusters/main"
	var pair [2]Tree
	for side, version := range order {
		repo := overlappingInstance(t, syncPath)
		if version == 1 {
			testutil.WriteFile(
				t,
				repo,
				syncPath+"/kustomization.yaml",
				manifesttest.YAML(
					types.Kustomization{
						APIVersion: types.KustomizationVersion,
						Kind:       types.KustomizationKind,
						Resources: []string{
							"flux-instance.yaml",
							"instance-release.yaml",
						},
					},
				),
			)
		}
		pair[side] = Tree{
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
			RepoRoot: repo,
			Path:     filepath.Join(repo, syncPath),
			Input:    testDirectoryInput(t, repo),
			SelfURLs: []string{self},
		}
	}
	pair[0].BaseInput, pair[1].BaseInput = pair[1].Input, pair[0].Input
	runs, err := renderTreesForTest(t.Context(), t, pair[:], Config{Concurrency: 2})
	assert.NoError(t, err)
	assert.FatalIf(t, len(runs) != 2, "missing overlap comparison: %v", runs)
	projected, errs := Select(runs, err, []manifest.NamedResource{
		{Group: manifest.FluxKustomizeDomain, Kind: manifest.KindKustomization, Namespace: "flux-system"},
	}, nil)
	assert.NoError(t, errs.Selected)
	assert.NoError(t, errs.Remaining)
	assert.FatalIf(t, len(projected) != 2, "missing projected overlap comparison: %v", projected)
	for side, version := range order {
		assertGeneratedRootOverlap(t, runs[side].Result, projected[side], version)
	}
}

func assertGeneratedRootOverlap(t *testing.T, run *Result, result *selection.Result, version int) {
	t.Helper()
	id := manifest.NamedResource{
		Group: "monitoring.coreos.com", Kind: "PrometheusRule", Namespace: "flux-system", Name: "flux-instance-rules",
	}
	winner := [2]string{"sync", "flux-instance"}[version]
	for _, batches := range [][]manifest.DocumentBatch{run.Manifests, result.Manifests} {
		var parents, labels []string
		for _, batch := range batches {
			for _, doc := range batch.Documents {
				if manifest.DocIdentity(doc) != id {
					continue
				}
				meta, _ := doc["metadata"].(map[string]any)
				stamp, _ := meta["labels"].(map[string]any)
				label, _ := stamp[manifest.FluxKustomizeDomain+"/name"].(string)
				parents = append(parents, batch.Parent.Named().Name)
				labels = append(labels, label)
			}
		}
		assert.Diff(t, parents, []string{winner})
		assert.Diff(t, labels, []string{winner})
	}
	warnings := 0
	for i := range run.Warnings {
		warning := &run.Warnings[i]
		if warning.Resource == id && warning.Category == manifest.WarnConflictingProducers {
			warnings += warning.Count
		}
	}
	assert.Equal(t, warnings, 1-version)
}

func TestRenderTrees_GeneratedRootCoversBareDescendant(t *testing.T) {
	t.Parallel()
	const apps = "kubernetes/apps"
	const media = apps + "/media"
	for _, path := range []string{apps, media, media + "/plain"} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			repo := scopedInstance(t)
			testutil.WriteFile(t, repo, media+"/kustomization.yaml",
				manifesttest.Resources("flux-instance.yaml", "plain/deploy.yaml"),
			)
			testutil.WriteFile(
				t,
				repo,
				apps+"/kustomization.yaml",
				manifesttest.YAML(
					types.Kustomization{
						Resources: []string{"media", "sibling"},
						Patches: []types.Patch{
							{
								Target: &types.Selector{Kind: "Deployment", Name: "plain"},
								Patch: manifesttest.JSONPatch(
									"add",
									"/metadata/annotations",
									map[string]string{"review": "accepted-root"},
								),
							},
						},
					},
				),
			)

			var probes atomic.Int32
			if path != media+"/plain" {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					probes.Add(1)
					_, _ = w.Write([]byte(manifesttest.YAML(manifesttest.ConfigMap("", "sentinel", nil))))
				}))
				t.Cleanup(server.Close)
				testutil.WriteFile(t, repo, "kustomization.yaml",
					manifesttest.Resources("kubernetes/apps", server.URL+"/sentinel.yaml"))
			}
			runs, err := renderTreesForTest(t.Context(), t, []Tree{{
				ID:       manifest.TreeID{Cluster: "."},
				RepoRoot: repo,
				Path:     filepath.Join(repo, path),
				Input:    testDirectoryInput(t, repo),
				SelfURLs: []string{"https://github.com/example/fleet.git"},
			}}, Config{Concurrency: 2})
			assert.NoError(t, err)
			assert.FatalIf(t, len(runs) != 1 || runs[0].Result == nil, "missing result: %v", runs)
			root := testutil.KustomizationID("flux-system", "flux-system")
			assert.Equal(t, runs[0].entryBinding.Producer, root)
			assert.Equal(t, probes.Load(), int32(0))
			for _, batch := range runs[0].Result.Manifests {
				for _, doc := range batch.Documents {
					id := manifest.DocIdentity(doc)
					if id.Kind == "Deployment" && id.Name == "plain" {
						metadata := doc["metadata"].(map[string]any)
						annotations, _ := metadata["annotations"].(map[string]any)
						assert.Equal(t, annotations["review"], any("accepted-root"))
						return
					}
				}
			}
			t.Fatal("plain Deployment absent")
		})
	}
}

func scopedInstance(t *testing.T) string {
	t.Helper()
	instance := plexInstance("", "", nil)
	instance.Spec.Sync.URL = "https://github.com/example/fleet.git"
	instance.Spec.Cluster = nil
	return testutil.WriteTree(t, map[string]string{
		plexApps + "/media/flux-instance.yaml": manifesttest.YAML(instance),
		plexApps + "/media/plain/deploy.yaml": manifesttest.YAML(
			&appsv1.Deployment{Name: "plain", Namespace: "media"},
		),
		plexApps + "/sibling/kustomization.yaml": manifesttest.Resources("deploy.yaml"),
		plexApps + "/sibling/deploy.yaml":        manifesttest.YAML(&appsv1.Deployment{Name: "sibling"}),
	})
}

func overlappingInstance(t *testing.T, dir string) string {
	t.Helper()
	instance := plexInstance("sync", "", nil)
	instance.Spec.Cluster = nil
	instance.Spec.Sync.Path = "./" + dir
	ns := instance.Namespace
	source := manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: instance.Spec.Sync.Name}
	installer := testutil.HelmRelease("bootstrap", ns, "charts/bootstrap", source)
	owner := manifesttest.KustomizationFrom(
		ns,
		"flux-instance",
		"./"+dir+"/flux-instance",
		manifesttest.GitSource("", source.Name),
	)
	// Only the identity of this third-party resource participates in duplicate publication.
	rule := &metav1.PartialObjectMetadata{
		APIVersion: "monitoring.coreos.com/v1",
		Kind:       "PrometheusRule",
		Namespace:  ns,
		Name:       "flux-instance-rules",
	}
	return newPlexCheckout(t, map[string]string{
		"charts/bootstrap/Chart.yaml": manifesttest.ChartMetadata(
			installer.Name,
			"1.0.0",
		),
		plexTemplate:                              manifesttest.YAML(instance),
		dir + "/instance-release.yaml":            manifesttest.YAML(installer),
		dir + "/flux-instance.yaml":               manifesttest.YAML(owner),
		dir + "/flux-instance/kustomization.yaml": manifesttest.Resources("resources.yaml"),
		dir + "/flux-instance/resources.yaml":     manifesttest.YAML(rule),
	})
}
