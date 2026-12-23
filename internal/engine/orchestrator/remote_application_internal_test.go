package orchestrator

import (
	"path/filepath"
	"testing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_RemoteInstaller(t *testing.T) {
	t.Parallel()
	const syncRepository = "https://example.invalid/fleet.git"
	const source = "  sourceRef: {kind: GitRepository, name: flux-system}\n"
	const kubeConfig = "  kubeConfig: {secretRef: {name: child-kubeconfig}}\n"
	for _, tc := range []struct{ name, installer, template, path string }{
		{
			name:      "Kustomization",
			installer: testutil.KustomizationYAML("child-flux", "flux-system", kubeConfig+source+"  path: ./flux-child\n"),
			template:  "flux-child/instance.yaml", path: "clusters/child",
		},
		{
			name: "HelmRelease",
			installer: `apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata: {name: child-flux, namespace: flux-system}
spec:
` + kubeConfig + `  interval: 1h
  chart:
    spec:
      chart: ./charts/child
      sourceRef: {kind: GitRepository, name: flux-system}
  values:
    sync: {kind: GitRepository, url: ` + syncRepository + `, ref: refs/heads/main, path: clusters/child}
`,
			template: "charts/child/templates/instance.yaml", path: "{{ .Values.sync.path }}",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(t, root, "clusters/mgmt/kustomization.yaml", "resources: [sync.yaml, child-flux.yaml]\n")
			testutil.WriteFile(t, root, "clusters/mgmt/sync.yaml", `apiVersion: source.toolkit.fluxcd.io/v1
kind: GitRepository
metadata: {name: flux-system, namespace: flux-system}
spec: {url: `+syncRepository+`, ref: {branch: main}}
---
`+testutil.KustomizationYAML("apps", "flux-system", source+"  path: ./apps\n"))
			testutil.WriteFile(t, root, "clusters/mgmt/child-flux.yaml", tc.installer)
			testutil.WriteFile(t, root, "charts/child/Chart.yaml", "apiVersion: v2\nname: child\nversion: 1.0.0\n")
			testutil.WriteFile(t, root, tc.template, `apiVersion: fluxcd.controlplane.io/v1
kind: FluxInstance
metadata: {name: flux, namespace: flux-system}
spec:
  distribution: {version: "2.x", registry: ghcr.io/fluxcd}
  sync: {kind: GitRepository, url: `+syncRepository+`, ref: refs/heads/main, path: `+tc.path+`}
`)
			testutil.WriteFile(t, root, "clusters/child/kustomization.yaml", "resources: [apps.yaml]\n")
			testutil.WriteFile(
				t,
				root,
				"clusters/child/apps.yaml",
				testutil.KustomizationYAML("apps", "flux-system", source+"  path: ./apps-child\n"),
			)
			testutil.WriteFile(t, root, "apps/cm.yaml", "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: demo}\n")
			testutil.WriteFile(
				t,
				root,
				"apps-child/cm.yaml",
				"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: child-only}\n",
			)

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
