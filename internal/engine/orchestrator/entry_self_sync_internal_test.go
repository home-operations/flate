package orchestrator

import (
	"path/filepath"
	"testing"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

const syncRepository = "https://example.invalid/fleet.git"

func TestRenderTrees_GeneratedInstallerUnderNativeEntry(t *testing.T) {
	t.Parallel()
	const file = "flux/instance.yaml"
	const entry = "clusters/test"
	trees := make([]Tree, 2)
	for side, version := range []string{"2.10.1", "2.10.2"} {
		root := t.TempDir()
		testutil.WriteFile(t, root, ".sourceignore", "docs/\n")
		testutil.WriteFile(t, root, entry+"/kustomization.yaml", "resources: [entry.yaml]\n")
		testutil.WriteFile(t, root, entry+"/entry.yaml", `apiVersion: source.toolkit.fluxcd.io/v1
kind: GitRepository
metadata: {name: fleet-main, namespace: fleet}
spec: {interval: 1m, url: `+syncRepository+`, ref: {branch: main}}
---
apiVersion: fluxcd.controlplane.io/v1
kind: ResourceSet
metadata: {name: clusters, namespace: fleet}
spec:
  inputs: [{cluster: test}]
  resourcesTemplate: |
    apiVersion: kustomize.toolkit.fluxcd.io/v1
    kind: Kustomization
    metadata: {name: '<< inputs.cluster >>-flux', namespace: fleet}
    spec:
      interval: 30m
      sourceRef: {kind: GitRepository, name: fleet-main}
      path: ./flux
      prune: true
`)
		testutil.WriteFile(t, root, file, syncInstance(version, entry))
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
			intervals := []string{"1h", "2h"}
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
				assert.Equal(t, spec["interval"], any(interval))
			}
		})
	}
}

type syncCase struct {
	name, entry        string
	roots              []manifest.NamedResource
	helm, build, patch bool
}

func (tc syncCase) trees(t *testing.T, intervals []string) []Tree {
	t.Helper()
	trees := make([]Tree, len(intervals))
	for i, interval := range intervals {
		root := t.TempDir()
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

func syncInstance(version, path string) string {
	return `apiVersion: fluxcd.controlplane.io/v1
kind: FluxInstance
metadata: {name: flux, namespace: flux-system}
spec:
  distribution: {version: "` + version + `", registry: ghcr.io/fluxcd}
  sync: {kind: GitRepository, url: ` + syncRepository + `, ref: refs/heads/main, path: ` + path + `}
`
}

func writeSyncInstaller(t *testing.T, root, interval string, helm bool) {
	t.Helper()
	const installer = "kubernetes/apps/flux-system/flux-instance"
	const app = "kubernetes/apps/default/demo"
	const source = "  sourceRef: {kind: GitRepository, name: flux-system, namespace: flux-system}\n"
	testutil.WriteFile(
		t,
		root,
		"kubernetes/apps/default/kustomization.yaml",
		"namespace: default\nresources: [demo/ks.yaml]\n",
	)
	testutil.WriteFile(t, root, app+"/ks.yaml", testutil.KustomizationYAML("demo", "default",
		"  interval: "+interval+"\n  targetNamespace: default\n  path: ./"+app+"/app\n"+source))
	testutil.WriteFile(t, root, app+"/app/kustomization.yaml", "resources: [cm.yaml]\n")
	testutil.WriteFile(t, root, app+"/app/cm.yaml", "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: demo}\n")
	testutil.WriteFile(
		t,
		root,
		"kubernetes/apps/flux-system/kustomization.yaml",
		"namespace: flux-system\nresources: [flux-instance/ks.yaml]\n",
	)
	dir := installer
	if helm {
		dir += "/app"
		testutil.WriteFile(t, root, dir+"/kustomization.yaml", "resources: [helmrelease.yaml]\n")
	} else {
		testutil.WriteFile(t, root, dir+"/kustomization.yaml", "resources: [instance.yaml]\n")
		testutil.WriteFile(t, root, dir+"/instance.yaml", syncInstance("2.x", "kubernetes"))
	}
	testutil.WriteFile(t, root, installer+"/ks.yaml", testutil.KustomizationYAML("flux-instance", "flux-system",
		"  interval: 1h\n  targetNamespace: flux-system\n  path: ./"+dir+"\n"+source))
}

func writeSyncChart(t *testing.T, root string, patch bool) {
	t.Helper()
	const dir = "kubernetes/apps/flux-system/flux-instance/app"
	testutil.WriteFile(t, root, dir+"/helmrelease.yaml", `apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata: {name: flux-instance}
spec:
  interval: 1h
  chart:
    spec:
      chart: ./charts/flux-instance
      sourceRef: {kind: GitRepository, name: flux-system, namespace: flux-system}
  values:
    sync: {kind: GitRepository, url: `+syncRepository+`, ref: refs/heads/main, path: kubernetes}
`)
	testutil.WriteFile(
		t,
		root,
		"charts/flux-instance/Chart.yaml",
		"apiVersion: v2\nname: flux-instance\nversion: 1.0.0\n",
	)
	instance := syncInstance("2.x", "{{ .Values.sync.path }}")
	if patch {
		instance += `  kustomize:
    patches:
      - target: {kind: GitRepository, name: flux-system}
        patch: |-
          - op: add
            path: /spec/ignore
            value: docs/
`
	} else {
		testutil.WriteFile(t, root, ".sourceignore", "docs/\n")
	}
	testutil.WriteFile(t, root, "charts/flux-instance/templates/instance.yaml", instance)
}
