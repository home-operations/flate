package orchestrator

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/kustomize/api/types"

	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func enclosingDeployment(name string) *appsv1.Deployment {
	labels := map[string]string{"app": name}
	return &appsv1.Deployment{Name: name, Namespace: "default", Spec: appsv1.DeploymentSpec{
		Selector: &metav1.LabelSelector{MatchLabels: labels},
		Template: corev1.PodTemplateSpec{
			Labels: labels,
			Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
		},
	}}
}

func syncOwnerLabels() map[string]string {
	return map[string]string{
		kustomizev1.GroupVersion.Group + "/name":      "flux-system",
		kustomizev1.GroupVersion.Group + "/namespace": "flux-system",
	}
}

func instanceRecipe(op, path string, value any) types.Patch {
	recipe := fluxopv1.Kustomize{Patches: []fluxpatch.Patch{{
		Target: &fluxpatch.Selector{Kind: kustomizev1.KustomizationKind, Name: "flux-system"},
		Patch:  manifesttest.JSONPatch("add", path, value),
	}}}
	return types.Patch{
		Target: &types.Selector{Kind: fluxopv1.FluxInstanceKind, Name: fluxopv1.DefaultInstanceName},
		Patch:  manifesttest.JSONPatch(op, "/spec/kustomize", recipe),
	}
}

func TestRenderTrees_EnclosingPackageScope(t *testing.T) {
	t.Parallel()
	const apps = "kubernetes/apps"
	const media = apps + "/media"
	const plain = media + "/plain"
	invalid := manifesttest.Document(&helmv2.HelmRelease{Name: "bad", Namespace: "media"})
	invalid["spec"] = "invalid"
	body := []byte(manifesttest.YAML(invalid))
	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(body) }),
	)
	t.Cleanup(server.Close)
	for _, tc := range []struct {
		name, requested               string
		appsResources, mediaResources []string
		instancePath                  string
		invalidPatch                  bool
		extra                         map[string]string
		wantRoot                      bool
		probes                        uint64
	}{
		{
			name: "reached authored package", requested: media, probes: 1,
			appsResources: []string{"flux-instance.yaml", "media", "media/unlisted.yaml"}, mediaResources: []string{"plain/deploy.yaml"},
			instancePath: apps + "/flux-instance.yaml", wantRoot: true,
		},
		{
			name: "reached bare directory", requested: plain, probes: 1,
			appsResources: []string{"flux-instance.yaml", "media"}, mediaResources: []string{"plain/deploy.yaml"},
			instancePath: apps + "/flux-instance.yaml", wantRoot: true,
		},
		{
			name: "repository root enclosing package", requested: plain, probes: 2,
			appsResources: []string{"media/plain/deploy.yaml"}, instancePath: "clusters/main/flux-instance.yaml", wantRoot: true,
			extra: map[string]string{
				"kustomization.yaml": manifesttest.Resources("clusters/main/flux-instance.yaml", "kubernetes/apps"),
			},
		},
		{
			name: "enclosing package with decode failure", requested: media, probes: 2,
			appsResources: []string{"media"}, mediaResources: []string{"plain/deploy.yaml"},
			instancePath: "kubernetes/flux-instance.yaml", wantRoot: true,
			extra: map[string]string{
				"kubernetes/kustomization.yaml": manifesttest.Resources("flux-instance.yaml", "apps", server.URL+"/bad.yaml"),
			},
		},
		{
			name: "nested packages with the same instance", requested: media, probes: 2,
			appsResources: []string{"flux-instance.yaml", "media"}, mediaResources: []string{"plain/deploy.yaml"},
			instancePath: apps + "/flux-instance.yaml", wantRoot: true,
			extra: map[string]string{"kubernetes/kustomization.yaml": manifesttest.Resources("apps")},
		},
		{
			name: "runnable sibling in the declaring package", requested: media, probes: 2,
			appsResources: []string{"media"}, mediaResources: []string{"plain/deploy.yaml"},
			instancePath: "kubernetes/flux-instance.yaml", wantRoot: true,
			extra: map[string]string{
				"kubernetes/kustomization.yaml": manifesttest.Resources("flux-instance.yaml", "sibling.yaml", "apps"),
				"kubernetes/sibling.yaml":       manifesttest.YAML(manifesttest.KustomizationFrom("apps", "sibling", "./absent", manifesttest.GitSource("", "absent"))),
			},
		},
		{
			name: "disjoint effective sync path", requested: plain, probes: 2,
			appsResources: []string{"media/plain/deploy.yaml"}, instancePath: "kubernetes/flux-instance.yaml",
			extra: map[string]string{"kubernetes/kustomization.yaml": manifesttest.YAML(types.Kustomization{Resources: []string{"apps", "flux-instance.yaml"}, Patches: []types.Patch{{Target: &types.Selector{Kind: fluxopv1.FluxInstanceKind}, Patch: manifesttest.JSONPatch("replace", "/spec/sync/path", "kubernetes/other")}}})},
		},
		{
			name: "invalid private generation", requested: plain, probes: 1,
			appsResources: []string{"flux-instance.yaml", "media"}, mediaResources: []string{"plain/deploy.yaml"},
			instancePath: apps + "/flux-instance.yaml",
			invalidPatch: true,
		},
		{
			name: "no instance", requested: plain, probes: 1, appsResources: []string{"media/plain/deploy.yaml"},
		},
		{
			name: "broken enclosing package", requested: plain, probes: 2,
			appsResources: []string{"flux-instance.yaml", "media"}, mediaResources: []string{"plain/deploy.yaml", "missing.yaml"},
			instancePath: apps + "/flux-instance.yaml",
		},
		{
			name: "unreached bare directory", requested: plain,
			appsResources: []string{"flux-instance.yaml", "sibling"}, mediaResources: []string{"removed.yaml"},
			instancePath: apps + "/flux-instance.yaml",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := testutil.WriteTree(t, tc.extra)
			if tc.instancePath != "" {
				testutil.WriteFile(t, root, tc.instancePath, manifesttest.YAML(syncInstance("2.x", apps)))
			}
			testutil.WriteFile(t, root, plain+"/deploy.yaml", manifesttest.YAML(enclosingDeployment("plain")))
			testutil.WriteManifests(t, root, media+"/unlisted.yaml", manifesttest.ConfigMap("", "unlisted", nil))
			if len(tc.mediaResources) > 0 {
				testutil.WriteFile(t, root, media+"/kustomization.yaml", manifesttest.Resources(tc.mediaResources...))
			}
			if slices.Contains(tc.appsResources, "sibling") {
				testutil.WriteFile(
					t,
					root,
					media+"/removed.yaml",
					manifesttest.YAML(enclosingDeployment("media-removed")),
				)
				testutil.WriteFile(t, root, apps+"/sibling/kustomization.yaml", manifesttest.Resources("deploy.yaml"))
				testutil.WriteFile(
					t,
					root,
					apps+"/sibling/deploy.yaml",
					manifesttest.YAML(enclosingDeployment("sibling")),
				)
			}
			pkg := types.Kustomization{Resources: tc.appsResources, Patches: []types.Patch{
				{
					Target: &types.Selector{Kind: "Deployment", Name: "plain"},
					Patch: manifesttest.JSONPatch(
						"add",
						"/metadata/annotations",
						map[string]string{"review": "accepted-root"},
					),
				},
			}}
			if tc.invalidPatch {
				pkg.Patches = append(pkg.Patches, instanceRecipe("add", "/missing/path", "invalid"))
			}
			testutil.WriteFile(t, root, apps+"/kustomization.yaml", manifesttest.YAML(pkg))
			runs, err := renderTreesForTest(t.Context(), t, []Tree{{
				ID:       manifest.TreeID{Cluster: "."},
				RepoRoot: root,
				Path:     filepath.Join(root, tc.requested),
				Input:    testDirectoryInput(t, root),
				SelfURLs: []string{syncRepository},
			}}, Config{Concurrency: 2, RecordWork: true})
			assert.NoError(t, err)
			assert.FatalIf(t, len(runs) != 1 || runs[0].Result == nil, "missing result: %v", runs)
			wantProducer := manifest.NewEntryKustomization(manifest.BootstrapSourceID, tc.requested, manifest.NamedResource{}).
				Named()
			var wantAnnotation any
			var warnings []manifest.Warning
			want := enclosingDeployment("plain")
			builds := map[manifest.NamedResource]uint64{{}: tc.probes + 1}
			result := runs[0].Result
			if tc.wantRoot {
				wantProducer = testutil.KustomizationID("flux-system", "flux-system")
				builds[wantProducer] = 1
				wantAnnotation = "accepted-root"
				want.Annotations = map[string]string{"review": "accepted-root"}
				want.Labels = syncOwnerLabels()
			} else {
				public := testutil.KustomizationID("flux-system", "flux-system")
				assert.Equal(t, workCounts(result.Work, public, manifest.WorkKustomize).Attempts, uint64(0))

				warnings = []manifest.Warning{{
					Category: manifest.WarnEmptyScan, Count: 1,
					Message: "no Flux Kustomization or HelmRelease objects found under the input path",
				}}
			}
			assert.Diff(t, witnessWork(result.Work, manifest.WorkKustomize), builds)
			assert.Equal(t, runs[0].entryBinding.Descendant != "", tc.wantRoot)
			assert.Equal(t, runs[0].entryBinding.Producer, wantProducer)
			doc := enclosingPackageDeployment(t, result, wantProducer)
			metadata := doc["metadata"].(map[string]any)
			annotations, _ := metadata["annotations"].(map[string]any)
			assert.Equal(t, annotations["review"], wantAnnotation)
			assert.Diff(t, result.Warnings, warnings)
			assert.Diff(t, serializeManifestBatches(t, result.Manifests, ""), "---\n"+manifesttest.YAML(want))
		})
	}
	t.Run("component reach", testEnclosingPackageComponentReach)
	t.Run("different nested recipes", testEnclosingPackageNestedRecipes)
	t.Run("ordinary instance shares the rejected root identity", testEnclosingPackageSharedIdentity)
}

func testEnclosingPackageSharedIdentity(t *testing.T) {
	t.Parallel()

	root := testutil.TempDir(t)
	for path, data := range map[string]string{
		"kustomization.yaml":          manifesttest.YAML(types.Kustomization{Resources: []string{"apps"}, Patches: []types.Patch{{Target: &types.Selector{Kind: fluxopv1.FluxInstanceKind, Name: "flux"}, Patch: manifesttest.JSONPatch("replace", "/spec/sync/path", "disjoint")}}}),
		"apps/kustomization.yaml":     manifesttest.Resources("configmap.yaml", "instance.yaml"),
		"apps/configmap.yaml":         manifesttest.YAML(manifesttest.ConfigMap("", "ordinary", nil)),
		"apps/instance.yaml":          manifesttest.YAML(syncInstance("2.x", "apps")),
		"disjoint/kustomization.yaml": manifesttest.Resources(),
	} {
		testutil.WriteFile(t, root, path, data)
	}
	runs, err := renderTreesForTest(t.Context(), t, []Tree{{
		ID: manifest.TreeID{Cluster: "."}, RepoRoot: root, Path: filepath.Join(root, "apps"),
		Input: testDirectoryInput(t, root), SelfURLs: []string{syncRepository},
	}}, Config{Concurrency: 2, RecordWork: true})
	assert.NoError(t, err)
	assert.FatalIf(t, len(runs) != 1 || runs[0].Result == nil, "missing result: %v", runs)
	run := runs[0]
	producer := testutil.KustomizationID("flux-system", "flux-system")
	assert.Equal(t, run.entryBinding.Producer, producer)
	ks, ok := run.Store().GetDeclaration(producer).(*manifest.Kustomization)
	assert.FatalIf(t, !ok, "missing selected recipe: %v", ks)
	assert.Equal(t, ks.Path, "apps")
	assert.Diff(t, run.Result.Warnings, []manifest.Warning(nil))
	assert.Diff(t, witnessWork(run.Result.Work, manifest.WorkKustomize), map[manifest.NamedResource]uint64{producer: 1})
	ordinary := manifesttest.ConfigMap("", "ordinary", nil)
	ordinary.Labels = syncOwnerLabels()
	instance := syncInstance("2.x", "apps")
	instance.Labels = syncOwnerLabels()
	source := manifesttest.GitRepository("flux-system", "flux-system", syncRepository)
	source.Spec.Interval.Duration = time.Minute
	source.Spec.Reference = &sourcev1.GitRepositoryRef{Name: "refs/heads/main"}
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"flux-system",
		"apps",
		manifesttest.GitSource("", "flux-system"),
	)
	owner.Spec.Interval.Duration = 10 * time.Minute
	owner.Spec.Prune = true
	// Generated sync objects contain only the desired state, without a status field.
	sourceDoc, ownerDoc := manifesttest.Document(source), manifesttest.Document(owner)
	delete(sourceDoc, "status")
	delete(ownerDoc, "status")
	want := "---\n" + manifesttest.Manifests(
		ordinary,
		instance,
	) + "---\n" + manifesttest.YAML(
		sourceDoc,
	) + "---\n" + manifesttest.YAML(
		ownerDoc,
	)
	assert.Diff(t, serializeManifestBatches(t, run.Result.Manifests, ""), want)
}

func testEnclosingPackageNestedRecipes(t *testing.T) {
	t.Parallel()
	const entry = "apps/sync/media"

	nested := syncInstance("2.x", "apps/sync")
	nested.Spec.Kustomize = &fluxopv1.Kustomize{Patches: []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: kustomizev1.KustomizationKind, Name: "flux-system"},
			Patch: manifesttest.JSONPatch(
				"add",
				"/spec/commonMetadata",
				kustomizev1.CommonMetadata{Annotations: map[string]string{"recipe": "nested"}},
			),
		},
	}}
	outer := kustomizev1.CommonMetadata{Annotations: map[string]string{"recipe": "outer"}}
	root := testutil.TempDir(t)
	for path, source := range map[string]string{
		"apps/instance.yaml":           manifesttest.YAML(nested),
		"apps/kustomization.yaml":      manifesttest.Resources("instance.yaml", "sync"),
		"apps/sync/kustomization.yaml": manifesttest.Resources("media"),
		entry + "/kustomization.yaml":  manifesttest.Resources("configmap.yaml"),
		entry + "/configmap.yaml":      manifesttest.YAML(manifesttest.ConfigMap("default", "media", nil)),
		"kustomization.yaml":           manifesttest.YAML(types.Kustomization{Resources: []string{"apps"}, Patches: []types.Patch{instanceRecipe("replace", "/spec/commonMetadata", outer)}}),
	} {
		testutil.WriteFile(t, root, path, source)
	}
	for _, request := range []string{entry, "."} {
		t.Run(request, func(t *testing.T) {
			t.Parallel()
			runs, err := renderTreesForTest(t.Context(), t, []Tree{{
				ID: manifest.TreeID{Cluster: "."}, RepoRoot: root,
				Path: filepath.Join(root, request), Input: testDirectoryInput(t, root),
				SelfURLs: []string{syncRepository},
			}}, Config{Concurrency: 2})
			assert.NoError(t, err)
			assert.FatalIf(t, len(runs) != 1 || runs[0].Result == nil, "missing result: %v", runs)
			run := runs[0]
			producer := testutil.KustomizationID("flux-system", "flux-system")
			assert.Equal(t, run.entryBinding.Producer, producer)
			ks, ok := run.Store().GetDeclaration(producer).(*manifest.Kustomization)
			assert.FatalIf(t, !ok || ks.CommonMetadata == nil, "missing selected recipe: %v", ks)
			assert.Diff(t, ks.CommonMetadata.Annotations, map[string]string{"recipe": "outer"})
			assert.Diff(t, run.Result.Warnings, []manifest.Warning(nil))
			expected := manifesttest.ConfigMap("default", "media", nil)
			expected.Labels = syncOwnerLabels()
			expected.Annotations = outer.Annotations
			assert.Diff(t, serializeManifestBatches(t, run.Result.Manifests, ""), "---\n"+manifesttest.YAML(expected))
		})
	}
}

func testEnclosingPackageComponentReach(t *testing.T) {
	t.Parallel()
	const entry = "apps/media"

	instance := manifesttest.YAML(syncInstance("2.x", "apps"))
	component := types.Kustomization{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}
	patched := component
	patched.Patches = []types.Patch{{Path: "labels.yaml", Target: &types.Selector{Kind: manifest.KindConfigMap}}}
	effective := syncInstance("2.x", "apps")
	effective.Spec.Kustomize = &fluxopv1.Kustomize{Patches: []fluxpatch.Patch{{
		Target: &fluxpatch.Selector{Kind: kustomizev1.KustomizationKind, Name: "flux-system", Namespace: "flux-system"},
		Patch:  manifesttest.JSONPatch("add", "/spec/components", []string{"./parts"}),
	}}}
	for _, tc := range []struct {
		name, annotation string
		files            map[string]string
		wantRoot, full   bool
	}{
		{
			name: "authored component resource", wantRoot: true, full: true,
			files: map[string]string{
				"apps/instance.yaml":            instance,
				"apps/kustomization.yaml":       manifesttest.YAML(types.Kustomization{Resources: []string{"instance.yaml"}, Components: []string{"parts"}}),
				"apps/parts/kustomization.yaml": manifesttest.YAML(types.Kustomization{APIVersion: types.ComponentVersion, Kind: types.ComponentKind, Resources: []string{"../media"}}),
			},
		},
		{
			name: "effective recipe component resource", wantRoot: true,
			annotation: manifesttest.YAML(map[string]string{"path": "media/configmap.yaml"}),
			files: map[string]string{
				"instance.yaml":                 manifesttest.YAML(effective),
				"kustomization.yaml":            manifesttest.Resources("instance.yaml", "apps/media"),
				"apps/kustomization.yaml":       manifesttest.Resources(),
				"apps/parts/kustomization.yaml": manifesttest.YAML(types.Kustomization{APIVersion: types.ComponentVersion, Kind: types.ComponentKind, Resources: []string{"../media"}}),
			},
		},
		{
			name: "component declaration alone",
			files: map[string]string{
				"apps/instance.yaml":                  instance,
				"apps/kustomization.yaml":             manifesttest.YAML(types.Kustomization{Resources: []string{"instance.yaml"}, Components: []string{"media/parts"}}),
				"apps/media/parts/kustomization.yaml": manifesttest.YAML(component),
			},
		},
		{
			name: "patch input alone",
			files: map[string]string{
				"apps/instance.yaml":                  instance,
				"apps/kustomization.yaml":             manifesttest.YAML(types.Kustomization{Resources: []string{"instance.yaml"}, Components: []string{"media/parts"}}),
				"apps/media/parts/kustomization.yaml": manifesttest.YAML(patched),
				"apps/media/parts/labels.yaml":        manifesttest.JSONPatch("add", "/metadata/labels", map[string]string{"patched": "test"}),
			},
		},
		{
			name: "ignored component resource",
			files: map[string]string{
				".sourceignore":                       "/apps/media/parts/ignored.yaml\n",
				"apps/instance.yaml":                  instance,
				"apps/kustomization.yaml":             manifesttest.YAML(types.Kustomization{Resources: []string{"instance.yaml"}, Components: []string{"media/parts"}}),
				"apps/media/parts/kustomization.yaml": manifesttest.YAML(types.Kustomization{APIVersion: types.ComponentVersion, Kind: types.ComponentKind, Resources: []string{"ignored.yaml"}}),
				"apps/media/parts/ignored.yaml":       manifesttest.YAML(manifesttest.ConfigMap("default", "media", map[string]string{"mode": "test"})),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := testutil.TempDir(t)
			for file, data := range tc.files {
				testutil.WriteFile(t, root, file, data)
			}
			testutil.WriteFile(t, root, entry+"/kustomization.yaml", manifesttest.Resources("configmap.yaml"))
			testutil.WriteManifests(
				t,
				root,
				entry+"/configmap.yaml",
				manifesttest.ConfigMap("default", "media", map[string]string{"mode": "test"}),
			)
			render := func(request string) Rendered {
				runs, err := renderTreesForTest(t.Context(), t, []Tree{{
					ID: manifest.TreeID{Cluster: "."}, RepoRoot: root,
					Path: filepath.Join(root, request), Input: testDirectoryInput(t, root),
					SelfURLs: []string{syncRepository},
				}}, Config{Concurrency: 2})
				assert.NoError(t, err)
				assert.FatalIf(t, len(runs) != 1 || runs[0].Result == nil, "missing result: %v", runs)
				return runs[0]
			}
			run := render(entry)
			producer := manifest.NewEntryKustomization(manifest.BootstrapSourceID, entry, manifest.NamedResource{}).
				Named()
			expected := manifesttest.ConfigMap("default", "media", map[string]string{"mode": "test"})
			warnings := []manifest.Warning{{
				Category: manifest.WarnEmptyScan, Count: 1,
				Message: "no Flux Kustomization or HelmRelease objects found under the input path",
			}}
			if tc.wantRoot {
				producer = testutil.KustomizationID("flux-system", "flux-system")
				expected.Labels = syncOwnerLabels()
				if tc.annotation != "" {
					expected.Annotations = map[string]string{"config.kubernetes.io/origin": tc.annotation}
				}
				warnings = nil
			}
			want := "---\n" + manifesttest.YAML(expected)
			result := run.Result
			assert.Equal(t, run.entryBinding.Producer, producer)
			assert.Equal(t, len(outputByParent(result.Manifests)[producer]), 1)
			assert.Diff(t, serializeManifestBatches(t, result.Manifests, ""), want)
			assert.Diff(t, result.Warnings, warnings)
			if tc.full {
				full := render("apps")
				assert.Equal(t, full.entryBinding.Producer, producer)
				assert.Diff(t, serializeManifestBatches(t, full.Result.Manifests, "ConfigMap"), want)
				assert.Diff(t, full.Result.Warnings, warnings)
			}
		})
	}
}

func enclosingPackageDeployment(t *testing.T, result *Result, producer manifest.NamedResource) map[string]any {
	t.Helper()
	var deployments []map[string]any
	for _, doc := range outputByParent(result.Manifests)[producer] {
		id := manifest.DocIdentity(doc)
		assert.FatalIf(t, id.Name == "unlisted", "document outside the requested inventory: %v", id)
		if id.Kind == "Deployment" && id.Name == "plain" {
			deployments = append(deployments, doc)
		}
	}
	assert.FatalIf(t, len(deployments) != 1, "expected one plain Deployment: %v", deployments)
	return deployments[0]
}

func TestRenderTrees_SeparateInstancePackage(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	testutil.WriteFile(
		t,
		root,
		"kubernetes/apps/media/plain/deploy.yaml",
		manifesttest.YAML(enclosingDeployment("plain")),
	)
	testutil.WriteFile(
		t,
		root,
		"clusters/main/flux-instance.yaml",
		manifesttest.YAML(syncInstance("2.x", "kubernetes/apps")),
	)
	annotations := map[string]string{"witness.example/producer": "cluster-package"}
	pkg := types.Kustomization{Resources: []string{"flux-instance.yaml"}, Patches: []types.Patch{
		instanceRecipe("add", "/spec/commonMetadata", kustomizev1.CommonMetadata{Annotations: annotations}),
	}}
	testutil.WriteFile(t, root, "clusters/main/kustomization.yaml", manifesttest.YAML(pkg))
	for _, tc := range []struct{ name, path, kind string }{
		{"ancestor", ".", "Deployment"}, {"equal", "kubernetes/apps", ""}, {"descendant", "kubernetes/apps/media", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runs, err := renderTreesForTest(t.Context(), t, []Tree{{
				ID: manifest.TreeID{Cluster: "."}, RepoRoot: root,
				Path: filepath.Join(root, tc.path), Input: testDirectoryInput(t, root),
				SelfURLs: []string{syncRepository},
			}}, Config{Concurrency: 2})
			assert.NoError(t, err)
			assert.FatalIf(t, len(runs) != 1 || runs[0].Result == nil, "missing result: %v", runs)
			producer := manifest.NewEntryKustomization(manifest.BootstrapSourceID, tc.path, manifest.NamedResource{}).
				Named()
			warnings := []manifest.Warning{{
				Category: manifest.WarnEmptyScan, Count: 1,
				Message: "no Flux Kustomization or HelmRelease objects found under the input path",
			}}
			expected := enclosingDeployment("plain")
			if tc.path == "." {
				expected.Annotations = annotations
				expected.Labels = syncOwnerLabels()
				producer, warnings = testutil.KustomizationID("flux-system", "flux-system"), nil
			}
			assert.Equal(t, runs[0].entryBinding.Producer, producer)
			assert.Diff(t, runs[0].Result.Warnings, warnings)
			assert.Diff(
				t,
				serializeManifestBatches(t, runs[0].Result.Manifests, tc.kind),
				"---\n"+manifesttest.YAML(expected),
			)
		})
	}
}

func serializeManifestBatches(t *testing.T, batches []manifest.DocumentBatch, kind string) string {
	t.Helper()
	var output strings.Builder
	for _, batch := range batches {
		for _, document := range batch.Documents {
			if kind != "" && manifest.DocKind(document) != kind {
				continue
			}
			data, err := yaml.Marshal(document)
			assert.NoError(t, err)
			output.WriteString("---\n")
			output.Write(data)
		}
	}
	return output.String()
}
