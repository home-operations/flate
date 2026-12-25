package orchestrator

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	helmregistry "helm.sh/helm/v4/pkg/registry"

	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/testutil/networktest"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/baseline"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_OCIMachineCredentialBothSides(t *testing.T) {
	t.Parallel()
	registry := testutil.NewChartRegistry(t, []map[string]string{
		{
			"demo/Chart.yaml": manifesttest.ChartMetadata("demo", "0.1.0"),
			"demo/templates/cm.yaml": manifesttest.YAML(
				manifesttest.ConfigMap("", "result", map[string]string{"value": "{{ .Values.value }}"}),
			),
		},
	}, true)
	parsed, err := url.Parse(registry.URL)
	assert.NoError(t, err)
	registryConfig := filepath.Join(t.TempDir(), "config.json")
	testutil.WriteFileAt(
		t,
		registryConfig,
		fmt.Sprintf(`{"auths":{%q:{"username":"fixture","password":"fixture-password"}}}`, parsed.Host),
	)
	trees := make([]Tree, 0, 2)
	for side := range 2 {
		root := t.TempDir()
		testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("oci.yaml", "hr.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"oci.yaml",
			&sourcev1.OCIRepository{
				Name:      "chart",
				Namespace: "apps",
				Spec: sourcev1.OCIRepositorySpec{
					Interval:  &metav1.Duration{Duration: time.Minute},
					URL:       registry.URL,
					Reference: &sourcev1.OCIRepositoryRef{Tag: "0.1.0"},
					Insecure:  true,
					LayerSelector: &sourcev1.OCILayerSelector{
						MediaType: helmregistry.ChartLayerMediaType,
						Operation: "copy",
					},
				},
			},
		)
		testutil.WriteManifests(
			t,
			root,
			"hr.yaml",
			&helmv2.HelmRelease{
				Name:      "consumer",
				Namespace: "apps",
				Spec: helmv2.HelmReleaseSpec{
					Interval: metav1.Duration{Duration: time.Minute},
					ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart"},
					Values:   manifesttest.JSON(map[string]string{"value": "side-" + strconv.Itoa(side)}),
				},
			},
		)
		trees = append(
			trees,
			Tree{
				RepoRoot:        root,
				Path:            root,
				ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
				ExternalChanges: detectChanges(t, []string{"hr.yaml"}, []string{"hr.yaml"}),
			},
		)
	}
	results, err := renderTreesForTest(t.Context(), t,
		trees,
		Config{
			CacheDir:       t.TempDir(),
			RegistryConfig: registryConfig,
			Concurrency:    2,
			Selection:      selection.Request{Changed: true},
		},
	)
	assert.NoError(t, err)
	assert.Equal(t, len(results), 2)
	source := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      manifest.KindOCIRepository,
		Namespace: "apps",
		Name:      "chart",
	}
	for _, result := range results {
		assert.NoError(t, result.Err)
		info, exists := result.store.GetStatus(source)
		assert.Equal(t, exists, true)
		assert.Equal(t, info.Status, store.StatusReady)
		assert.Equal(t, result.store.GetArtifact(source, store.ArtifactContent) != nil, true)
		assert.Equal(t, len(result.Result.Warnings), 0)
	}
	assert.Equal(t, registry.Authenticated.Load() > 0, true)
}

func TestRenderTrees_OCIMachineCredentialSnapshotIsolation(t *testing.T) {
	t.Parallel()
	registry := testutil.NewChartRegistry(t, []map[string]string{
		{
			"demo/Chart.yaml": manifesttest.ChartMetadata("demo", "0.1.0"),
			"demo/templates/cm.yaml": manifesttest.YAML(
				manifesttest.ConfigMap("", "result", map[string]string{"value": "{{ .Values.value }}"}),
			),
		},
	}, true)
	var unrelatedRequests atomic.Int64
	unrelated := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		unrelatedRequests.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer unrelated.Close()
	parsed, err := url.Parse(registry.URL)
	assert.NoError(t, err)
	registryConfig := filepath.Join(t.TempDir(), "config.json")
	testutil.WriteFileAt(
		t,
		registryConfig,
		fmt.Sprintf(`{"auths":{%q:{"username":"fixture","password":"fixture-password"}}}`, parsed.Host),
	)
	root := t.TempDir()
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"cluster-apps",
		"./apps",
		manifesttest.GitSource("", "flux-system"),
	)
	owner.Spec.Interval.Duration = time.Minute
	owner.Spec.Patches = []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: kustomizev1.KustomizationKind},
			Patch: manifesttest.Manifests(
				&kustomizev1.Kustomization{
					Name: "unused",
					Spec: kustomizev1.KustomizationSpec{
						Patches: []fluxpatch.Patch{
							{
								Target: &fluxpatch.Selector{Kind: helmv2.HelmReleaseKind},
								Patch: manifesttest.Manifests(
									&helmv2.HelmRelease{
										Name: "unused",
										Spec: helmv2.HelmReleaseSpec{
											DriftDetection: &helmv2.DriftDetection{Mode: "enabled"},
										},
									},
								),
							},
						},
					},
				},
			),
		},
	}
	testutil.WriteManifests(t, root, "entry/ks.yaml", owner)

	for _, name := range []string{"selected", "unrelated"} {
		testutil.WriteFile(
			t,
			root,
			"apps/"+name+"/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					Resources: []string{"ks.yaml"},
					Transformers: []string{
						manifesttest.YAML(
							manifesttest.Builtin(
								"apply-ns",
								&builtins.NamespaceTransformerPlugin{
									UnsetOnly: false,
									FieldSpecs: []types.FieldSpec{
										{
											Path:               "spec/targetNamespace",
											Group:              "kustomize.toolkit.fluxcd.io",
											Kind:               kustomizev1.KustomizationKind,
											CreateIfNotPresent: true,
										},
									},
									Namespace: "apps",
								},
							),
						),
					},
				},
			),
		)
		nameOwner := manifesttest.KustomizationFrom(
			"",
			name,
			"./apps/"+name+"/app",
			manifesttest.GitSource("flux-system", "flux-system"),
		)
		nameOwner.Spec.Interval.Duration = time.Minute
		nameOwner.Spec.TargetNamespace = "apps"
		testutil.WriteManifests(t, root, "apps/"+name+"/ks.yaml", nameOwner)
		testutil.WriteFile(
			t,
			root,
			"apps/"+name+"/app/kustomization.yaml",
			manifesttest.Resources("oci.yaml", "hr.yaml"),
		)
		target := registry.URL
		if name == "unrelated" {
			target = "oci://" + strings.TrimPrefix(unrelated.URL, "https://") + "/unrelated"
		}
		testutil.WriteManifests(
			t,
			root,
			"apps/"+name+"/app/oci.yaml",
			&sourcev1.OCIRepository{
				Name: name,
				Spec: sourcev1.OCIRepositorySpec{
					Interval:  &metav1.Duration{Duration: time.Minute},
					URL:       target,
					Reference: &sourcev1.OCIRepositoryRef{Tag: "0.1.0"},
					Insecure:  true,
					LayerSelector: &sourcev1.OCILayerSelector{
						MediaType: helmregistry.ChartLayerMediaType,
						Operation: "copy",
					},
				},
			},
		)
		testutil.WriteManifests(
			t,
			root,
			"apps/"+name+"/app/hr.yaml",
			&helmv2.HelmRelease{
				Name: name,
				Spec: helmv2.HelmReleaseSpec{
					Interval: metav1.Duration{Duration: time.Minute},
					ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: name},
					Values:   manifesttest.JSON(map[string]string{"value": "old"}),
				},
			},
		)
	}
	repo := testutil.GitInit(t, root)
	testutil.GitCommitAll(
		t,
		repo,
		"fixture",
		&git.CommitOptions{Author: &object.Signature{Name: "Fixture", Email: "fixture@example.test"}},
	)
	testutil.WriteManifests(
		t,
		root,
		"apps/selected/app/hr.yaml",
		&helmv2.HelmRelease{
			Name: "selected",
			Spec: helmv2.HelmReleaseSpec{
				Interval: metav1.Duration{Duration: time.Minute},
				ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "selected"},
				Values:   manifesttest.JSON(map[string]string{"value": "new"}),
			},
		},
	)
	cache, err := sourcecache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	defer cache.Close()
	inputs, err := baseline.AutoResolve(
		t.Context(),
		baseline.Config{Network: networktest.New(t), Path: filepath.Join(root, "entry"), Base: "HEAD", Cache: cache},
	)
	assert.NoError(t, err)
	trees := []Tree{
		{
			ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
			Path:            inputs.BaseScanPath,
			SelfURLs:        inputs.SelfURLs,
			Input:           inputs.BaseInput,
			BaseInput:       inputs.Source,
			ExternalChanges: inputs.Changes,
		},
		{
			ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
			Path:            inputs.ScanPath,
			SelfURLs:        inputs.SelfURLs,
			Input:           inputs.Source,
			BaseInput:       inputs.BaseInput,
			ExternalChanges: inputs.Changes,
		},
	}
	results, err := renderTreesForTest(t.Context(), t,
		trees,
		Config{
			Cache:          cache,
			RegistryConfig: registryConfig,
			Concurrency:    2,
			Selection:      selection.Request{Changed: true},
		},
	)
	assert.NoError(t, err)
	assert.Equal(t, len(results), 2)
	source := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindOCIRepository,
		Namespace: "apps",
		Name:      "selected",
	}
	for _, result := range results {
		assert.NoError(t, result.Err)
		info, exists := result.store.GetStatus(source)
		assert.Equal(t, exists, true)
		assert.Equal(t, info.Status, store.StatusReady)
		assert.Equal(t, result.store.GetArtifact(source, store.ArtifactContent) != nil, true)
		assert.Equal(t, len(result.Result.Warnings), 0)
	}
	assert.Equal(t, registry.Authenticated.Load() > 0, true)
	assert.Equal(t, unrelatedRequests.Load(), int64(0))
}
