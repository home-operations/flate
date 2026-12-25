package orchestrator

import (
	"path/filepath"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxmeta "github.com/fluxcd/pkg/apis/meta"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_RemoteInstaller(t *testing.T) {
	t.Parallel()
	const syncRepository = "https://example.invalid/fleet.git"
	for _, tc := range []struct{ name, installer, template, path string }{
		{
			name:      "Kustomization",
			installer: manifesttest.YAML(&kustomizev1.Kustomization{Namespace: "flux-system", Name: "child-flux", Spec: kustomizev1.KustomizationSpec{Path: "./flux-child", SourceRef: manifesttest.GitSource("", "flux-system"), KubeConfig: &fluxmeta.KubeConfigReference{SecretRef: &fluxmeta.SecretKeyReference{Name: "child-kubeconfig"}}}}),
			template:  "flux-child/instance.yaml", path: "clusters/child",
		},
		{
			name:      "HelmRelease",
			installer: manifesttest.YAML(&helmv2.HelmRelease{Name: "child-flux", Namespace: "flux-system", Spec: helmv2.HelmReleaseSpec{KubeConfig: &fluxmeta.KubeConfigReference{SecretRef: &fluxmeta.SecretKeyReference{Name: "child-kubeconfig"}}, Interval: metav1.Duration{Duration: time.Hour}, Chart: &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{Chart: "./charts/child", SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: sourcev1.GitRepositoryKind, Name: "flux-system"}}}, Values: manifesttest.JSON(map[string]any{"sync": map[string]any{"kind": "GitRepository", "url": "https://example.invalid/fleet.git", "ref": "refs/heads/main", "path": "clusters/child"}})}}),
			template:  "charts/child/templates/instance.yaml", path: "{{ .Values.sync.path }}",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := testutil.TempDir(t)
			testutil.WriteFile(
				t,
				root,
				"clusters/mgmt/kustomization.yaml",
				manifesttest.Resources("sync.yaml", "child-flux.yaml"),
			)
			testutil.WriteFile(
				t,
				root,
				"clusters/mgmt/sync.yaml",
				manifesttest.Manifests(
					&sourcev1.GitRepository{
						Name:      "flux-system",
						Namespace: "flux-system",
						Spec: sourcev1.GitRepositorySpec{
							URL:       "https://example.invalid/fleet.git",
							Reference: &sourcev1.GitRepositoryRef{Branch: "main"},
						},
					},
					manifesttest.KustomizationFrom(
						"flux-system",
						"apps",
						"./apps",
						manifesttest.GitSource("", "flux-system"),
					),
				),
			)
			testutil.WriteFile(t, root, "clusters/mgmt/child-flux.yaml", tc.installer)
			testutil.WriteFile(t, root, "charts/child/Chart.yaml", manifesttest.ChartMetadata("child", "1.0.0"))
			testutil.WriteFile(
				t,
				root,
				tc.template,
				manifesttest.YAML(
					&fluxopv1.FluxInstance{
						Name:      "flux",
						Namespace: "flux-system",
						Spec: fluxopv1.FluxInstanceSpec{
							Distribution: fluxopv1.Distribution{Version: "2.x", Registry: "ghcr.io/fluxcd"},
							Sync: &fluxopv1.Sync{
								Kind: sourcev1.GitRepositoryKind,
								URL:  "https://example.invalid/fleet.git",
								Ref:  "refs/heads/main",
								Path: tc.path,
							},
						},
					},
				),
			)
			testutil.WriteFile(t, root, "clusters/child/kustomization.yaml", manifesttest.Resources("apps.yaml"))
			testutil.WriteManifests(
				t,
				root,
				"clusters/child/apps.yaml",
				manifesttest.KustomizationFrom(
					"flux-system",
					"apps",
					"./apps-child",
					manifesttest.GitSource("", "flux-system"),
				),
			)
			testutil.WriteManifests(t, root, "apps/cm.yaml", manifesttest.ConfigMap("", "demo", nil))
			testutil.WriteManifests(t, root, "apps-child/cm.yaml", manifesttest.ConfigMap("", "child-only", nil))

			tree := Tree{
				RepoRoot: root, Path: filepath.Join(root, "clusters", "mgmt"), SelfURLs: []string{syncRepository},
				ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}, Input: testDirectoryInput(t, root),
			}
			runs, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{Concurrency: 2})
			assert.NoError(t, err)
			run := &runs[0]
			assert.NoError(t, run.Err)
			assert.Equal(t, len(run.Result.Warnings), 0)
			installerDocument(t, run.Result.Manifests, "FluxInstance", "flux")
			installerDocument(t, run.Result.Manifests, "ConfigMap", "demo")
			assert.Equal(t, installerDocument(t, run.Result.Manifests, "Kustomization", "apps")["path"], any("./apps"))
			assert.Equal(t, run.store.GetObject(testutil.KustomizationID("flux-system", "flux-system")) == nil, true)
			assert.Equal(t, len(run.store.ListObjects(manifest.FluxOperatorDomain, "FluxInstance")), 0)
		})
	}
}

func installerDocument(t *testing.T, batches []manifest.DocumentBatch, kind, name string) map[string]any {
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
